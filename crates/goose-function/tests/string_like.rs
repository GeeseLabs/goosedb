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

use goose_function::CompiledLikeMatcher;
use goose_function::FuncRegistry;
use goose_function::FunctionError;
use goose_function::string::LiteralLikeMatcher;
use goose_function::string::match_literal_like;
use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8FlatView;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;

// Independent dynamic programming oracle for LIKE differential tests.
#[derive(Default)]
struct LikeScratch {
    text: Vec<char>,
    state: Vec<bool>,
}

impl LikeScratch {
    fn matches(
        &mut self,
        text: &str,
        pattern: &str,
        escape: Option<char>,
    ) -> exn::Result<bool, FunctionError> {
        self.text.clear();
        self.text.extend(text.chars());
        self.state.clear();
        self.state.resize(self.text.len() + 1, false);
        self.state[0] = true;
        let mut chars = pattern.chars();
        while let Some(c) = chars.next() {
            if Some(c) != escape && c == '%' {
                for i in 1..self.state.len() {
                    self.state[i] |= self.state[i - 1];
                }
            } else {
                let escaped = Some(c) == escape;
                let c = if escaped {
                    chars
                        .next()
                        .ok_or_else(|| FunctionError::invalid_sql("Trailing LIKE escape"))?
                } else {
                    c
                };
                for i in (1..self.state.len()).rev() {
                    self.state[i] =
                        self.state[i - 1] && ((!escaped && c == '_') || c == self.text[i - 1]);
                }
                self.state[0] = false;
            }
        }
        Ok(self.state[self.text.len()])
    }
}

#[test]
fn literal_search_and_replace_match_utf8_reference() {
    let reg = FuncRegistry::get();
    for n in [0, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 63, 64, 65, 256] {
        let repeated = "a".repeat(n);
        let text = format!("🦆{repeated}b界{repeated}b");
        let suffix = format!("{repeated}b");
        for s in [text.as_str(), &repeated, "é🦆界🦆界", "abababa", ""] {
            for needle in [
                "", "a", "aa", "aaab", "aba", "🦆界", "界", "é", &suffix, &repeated,
            ] {
                let s_val = ScalarValue::Utf8(s.to_owned());
                let n_val = ScalarValue::Utf8(needle.to_owned());
                let contains = reg
                    .eval_scalar_func(
                        ScalarFunc::Contains,
                        &[s_val.clone(), n_val.clone()],
                        &DataType::Boolean,
                    )
                    .unwrap();
                assert_eq!(
                    contains,
                    ScalarValue::Boolean(s.contains(needle)),
                    "{s:?} contains {needle:?}"
                );
                let expected_pos = match s.find(needle) {
                    Some(byte_idx) => (s[..byte_idx].chars().count() + 1) as i64,
                    None => 0,
                };
                let pos = reg
                    .eval_scalar_func(
                        ScalarFunc::Strpos,
                        &[s_val.clone(), n_val.clone()],
                        &DataType::Int64,
                    )
                    .unwrap();
                assert_eq!(
                    pos,
                    ScalarValue::Int64(expected_pos),
                    "strpos({s:?}, {needle:?})"
                );
                let expected_replace = if needle.is_empty() {
                    s.to_owned()
                } else {
                    s.replace(needle, "ß!")
                };
                let replaced = reg
                    .eval_scalar_func(
                        ScalarFunc::Replace,
                        &[s_val, n_val, ScalarValue::Utf8("ß!".to_owned())],
                        &DataType::Utf8,
                    )
                    .unwrap();
                assert_eq!(
                    replaced,
                    ScalarValue::Utf8(expected_replace),
                    "replace({s:?}, {needle:?})"
                );
            }
        }
    }
}

#[test]
fn mixed_case_conversion_preserves_expansions_and_context() {
    let mut values: Vec<_> = (0..=14).map(|n| "Ab".repeat(7)[..n].to_owned()).collect();
    values.extend(
        [
            "ABCßxyz",
            "abcİxyz",
            "hiΣ",
            "aΣb",
            "aΣ\u{301}!",
            "ΣΩ",
            "界aßbΣc",
            "🌍text",
            "xﬃ",
        ]
        .map(str::to_owned),
    );
    let mut input = StringViewBuilder::with_capacity(values.len() + 1);
    for s in &values {
        input.append_str(s);
    }
    input.append_null();
    let input = Vector::Flat(input.finish());
    let reg = FuncRegistry::get();
    for upper in [true, false] {
        let func = if upper {
            ScalarFunc::Upper
        } else {
            ScalarFunc::Lower
        };
        let result = reg
            .eval_scalar(func, &[&input], None, &DataType::Utf8, input.len())
            .unwrap();
        for (i, s) in values.iter().enumerate() {
            let expected = if upper {
                s.to_uppercase()
            } else {
                s.to_lowercase()
            };
            assert_eq!(result.get_scalar(i), ScalarValue::Utf8(expected));
        }
        assert!(result.is_null(values.len()));
    }
}

#[test]
fn edges_count_characters_even_next_to_ascii_suffixes() {
    let reg = FuncRegistry::get();
    for s in ["", "abc", "éAB", "a界", "界🍏AB", "a🍏e\u{301}"] {
        let chars: Vec<_> = s.chars().collect();
        for n in [i64::MIN, -6, -3, -1, 0, 1, 2, 3, 6, i64::MAX] {
            let count = (n.unsigned_abs().min(chars.len() as u64)) as usize;
            let keep = if n < 0 { chars.len() - count } else { count };
            let left = reg
                .eval_scalar_func(
                    ScalarFunc::Left,
                    &[ScalarValue::Utf8(s.to_owned()), ScalarValue::Int64(n)],
                    &DataType::Utf8,
                )
                .unwrap();
            let right = reg
                .eval_scalar_func(
                    ScalarFunc::Right,
                    &[ScalarValue::Utf8(s.to_owned()), ScalarValue::Int64(n)],
                    &DataType::Utf8,
                )
                .unwrap();
            assert_eq!(
                left,
                ScalarValue::Utf8(chars[..keep].iter().collect::<String>())
            );
            assert_eq!(
                right,
                ScalarValue::Utf8(chars[chars.len() - keep..].iter().collect::<String>())
            );
        }
    }
}

#[test]
fn substring_counts_unicode_scalars_and_clamps_both_endpoints() {
    let reg = FuncRegistry::get();
    let indices = [i64::MIN, -8, -4, -1, 0, 1, 2, 5, 17, i64::MAX];
    for text in ["", "123456789", "🫛éa李", "abc😊e\u{301}é123456789"] {
        let chars: Vec<_> = text.chars().collect();
        let n = chars.len() as i128;
        for start in indices {
            for length in std::iter::once(None).chain(indices.map(Some)) {
                let pos = if start < 0 {
                    n + i128::from(start)
                } else {
                    i128::from(start) - 1
                };
                let end = length.map_or(n, |len| pos + i128::from(len));
                let lo = pos.min(end).clamp(0, n) as usize;
                let hi = pos.max(end).clamp(0, n) as usize;
                let expected: String = chars[lo..hi].iter().collect();
                let mut args = vec![
                    ScalarValue::Utf8(text.to_owned()),
                    ScalarValue::Int64(start),
                ];
                if let Some(len) = length {
                    args.push(ScalarValue::Int64(len));
                }
                let got = reg
                    .eval_scalar_func(ScalarFunc::Substring, &args, &DataType::Utf8)
                    .unwrap();
                assert_eq!(
                    got,
                    ScalarValue::Utf8(expected),
                    "{text:?}, {start}, {length:?}"
                );
            }
        }
    }
}

#[test]
fn slices_propagate_dictionary_nulls_arguments_and_selection() {
    let text = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("é字符😀".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let text = Vector::Dictionary(DictionaryVector {
        values: Arc::new(text.to_flat()),
        indices: AlignedBuffer::from_slice(&[0u32, 1, 0, 0, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, false, true, true])),
    });
    let length = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(2),
            ScalarValue::Int64(1),
            ScalarValue::Int64(1),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(-1),
        ],
    )
    .unwrap();
    let start = Vector::new_constant(ScalarValue::Int64(2), 5);
    let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false]));
    let reg = FuncRegistry::get();
    for (func, expected) in [(ScalarFunc::Left, "é字"), (ScalarFunc::Right, "符😀")] {
        let out = reg
            .eval_scalar(func, &[&text, &length], Some(&mask), &DataType::Utf8, 5)
            .unwrap();
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8(expected.into()));
        assert!((1..5).all(|i| out.is_null(i)));
    }
    let eval = |args: &[&Vector]| {
        reg.eval_scalar(ScalarFunc::Substring, args, Some(&mask), &DataType::Utf8, 5)
            .unwrap()
    };
    let out = eval(&[&text, &start, &length]);
    assert_eq!(out.get_scalar(0), ScalarValue::Utf8("字符".into()));
    assert!((1..5).all(|i| out.is_null(i)));
    let text = Vector::new_constant(ScalarValue::Utf8("βxyz".into()), 5);
    let out = eval(&[&text, &start]);
    assert_eq!(out.get_scalar(0), ScalarValue::Utf8("xyz".into()));
    assert!(out.is_null(4));
    let narrow = Vector::new_constant(ScalarValue::Int32(2), 5);
    let coerced = eval(&[&text, &narrow]);
    assert_eq!(coerced.get_scalar(0), out.get_scalar(0));
    assert!(coerced.is_null(4));
}

#[test]
fn text_and_binary_kernels_use_unicode_rules_and_skip_inactive_errors() {
    let strings = ["ascii", "Straße", "ΟΣ", "é"];
    let text = Vector::from_scalars(
        &DataType::Utf8,
        &strings.map(|s| ScalarValue::Utf8(s.to_owned())),
    )
    .unwrap();
    let reg = FuncRegistry::get();
    let len = strings.len();
    let upper = reg
        .eval_scalar(ScalarFunc::Upper, &[&text], None, &DataType::Utf8, len)
        .unwrap();
    let lower = reg
        .eval_scalar(ScalarFunc::Lower, &[&text], None, &DataType::Utf8, len)
        .unwrap();
    assert_eq!(upper.get_scalar(1), ScalarValue::Utf8("STRASSE".to_owned()));
    assert_eq!(lower.get_scalar(2), ScalarValue::Utf8("ος".to_owned()));
    let lengths = reg
        .eval_scalar(ScalarFunc::Length, &[&text], None, &DataType::Int32, len)
        .unwrap();
    let octets = reg
        .eval_scalar(
            ScalarFunc::OctetLength,
            &[&text],
            None,
            &DataType::Int32,
            len,
        )
        .unwrap();
    assert_eq!(lengths.get_scalar(1), ScalarValue::Int32(6));
    assert_eq!(octets.get_scalar(1), ScalarValue::Int32(7));
    let pattern = Vector::new_constant(ScalarValue::Utf8("%ß%".to_owned()), len);
    let like = reg
        .eval_scalar(
            ScalarFunc::Like,
            &[&text, &pattern],
            None,
            &DataType::Boolean,
            len,
        )
        .unwrap();
    assert_eq!(like.get_scalar(1), ScalarValue::Boolean(true));
    assert_eq!(like.get_scalar(0), ScalarValue::Boolean(false));
    let masked = SelectivityVector::from_bitmap(Bitmap::from_bools(&[false, false, false, true]));
    let hex = reg
        .eval_scalar(
            ScalarFunc::Hex,
            &[&text],
            Some(&masked),
            &DataType::Utf8,
            len,
        )
        .unwrap();
    assert_eq!(hex.get_scalar(3), ScalarValue::Utf8("C3A9".to_owned()));
    assert!(hex.is_null(0));
    let decode = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("zz".to_owned()),
            ScalarValue::Utf8("x".to_owned()),
            ScalarValue::Utf8("EF".to_owned()),
            ScalarValue::Utf8("C3a9".to_owned()),
        ],
    )
    .unwrap();
    let binary = reg
        .eval_scalar(
            ScalarFunc::Unhex,
            &[&decode],
            Some(&masked),
            &DataType::Binary,
            len,
        )
        .unwrap();
    assert_eq!(binary.get_scalar(3), ScalarValue::Binary(vec![0xc3, 0xa9]));
    assert!(binary.is_null(0));
}

#[test]
fn storage_hit_bits_exclude_null_and_unselected_rows() {
    let selected = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true]));
    let value = ScalarValue::Utf8("hello".into());
    let flat = Vector::from_scalars(
        &DataType::Utf8,
        &[
            value.clone(),
            value.clone(),
            ScalarValue::Null(DataType::Utf8),
            value.clone(),
        ],
    )
    .unwrap();
    let constant = Vector::new_constant(value, 4);
    for input in [&constant, &flat] {
        let text = input.view::<Utf8Type>().unwrap();
        for pattern in ["%", "he%", "hello", "_el%", "%ell%"] {
            let result = match_literal_like(text, pattern, false, Some(&selected)).unwrap();
            let Vector::Flat(FlatVector::Boolean { values, nulls, .. }) = result else {
                panic!("expected a flat hit mask");
            };
            let expected = Bitmap::from_bools(&[true, false, !input.is_null(2), true]);
            assert_eq!(values, expected);
            assert_eq!(nulls.unwrap(), expected);
        }
    }
}

#[test]
fn streaming_and_compiled_wildcards_agree_with_oracle() {
    let mut reference = LikeScratch::default();
    let reg = FuncRegistry::get();
    let texts = [
        "",
        "a",
        "雪",
        "!",
        "%",
        "_",
        "aaaa",
        "a雪",
        "雪a",
        "a!%",
        "a_b",
        "雪\n🦀",
        "aaa雪a",
    ];
    let text_vec = Vector::from_scalars(
        &DataType::Utf8,
        &texts.map(|t| ScalarValue::Utf8(t.to_owned())),
    )
    .unwrap();
    // Short patterns exercise adjacent, escaped and overlapping wildcards.
    let alphabet = ['a', '雪', '%', '_', '!'];
    for n in 0..=4 {
        for mut code in 0..alphabet.len().pow(n) {
            let pattern: String = (0..n)
                .map(|_| {
                    let c = alphabet[code % alphabet.len()];
                    code /= alphabet.len();
                    c
                })
                .collect();
            for escape in [None, Some('!'), Some('%'), Some('_'), Some('雪')] {
                let valid = reference.matches("", &pattern, escape).is_ok();
                let escape_str = escape.map(|c| c.to_string());
                let compiled = CompiledLikeMatcher::try_new(&pattern, escape_str.as_deref(), false);
                let pat_vec = Vector::new_constant(ScalarValue::Utf8(pattern.clone()), texts.len());
                let eval_out = match &escape_str {
                    Some(esc) => {
                        let esc_vec =
                            Vector::new_constant(ScalarValue::Utf8(esc.clone()), texts.len());
                        reg.eval_scalar(
                            ScalarFunc::Like,
                            &[&text_vec, &pat_vec, &esc_vec],
                            None,
                            &DataType::Boolean,
                            texts.len(),
                        )
                    }
                    None => reg.eval_scalar(
                        ScalarFunc::Like,
                        &[&text_vec, &pat_vec],
                        None,
                        &DataType::Boolean,
                        texts.len(),
                    ),
                };
                assert_eq!(eval_out.is_ok(), valid, "{pattern:?} {escape:?}");
                if !valid {
                    assert!(compiled.is_none(), "{pattern:?} {escape:?}");
                    continue;
                }
                let eval_out = eval_out.unwrap();
                let compiled_out = compiled.as_ref().map(|m| m.eval(&text_vec, None).unwrap());
                for (row, text) in texts.iter().enumerate() {
                    let expected =
                        ScalarValue::Boolean(reference.matches(text, &pattern, escape).unwrap());
                    assert_eq!(
                        eval_out.get_scalar(row),
                        expected,
                        "eval {text:?} LIKE {pattern:?} ESCAPE {escape:?}"
                    );
                    if let Some(ref cout) = compiled_out {
                        assert_eq!(
                            cout.get_scalar(row),
                            expected,
                            "compiled {text:?} LIKE {pattern:?} ESCAPE {escape:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn large_patterns_keep_the_streaming_matcher() {
    let pattern = "_%".repeat(1024);
    let mut matcher = LiteralLikeMatcher::new(&pattern, 100);
    assert!(matcher.matches(&"雪".repeat(1024)).unwrap());
    assert!(!matcher.matches(&"雪".repeat(1023)).unwrap());
}

#[test]
fn ordered_like_prefilter_keeps_boundaries_order_and_unicode() {
    let samples = [
        "begin-special-🫛-requests-end",
        "begin-requests-special-end",
        "begin-special-requests-wrong",
        "first-long-row-requ",
        "ests-special-finish",
        "begin-special requests requests-end",
        "begin-long-abcdef-end",
        "a long overlap aaa雪b",
        "aa雪c---later aa🦀b",
        "aa_---aab---aaab",
    ];
    let mut builder = StringViewBuilder::with_capacity(70);
    for text in samples.iter().cycle().take(70) {
        builder.try_append_str(text).unwrap();
    }
    let vec = Vector::Flat(builder.finish());
    let source = vec.view::<Utf8Type>().unwrap();
    for pattern in [
        "%special%requests%",
        "begin%special%requests%end",
        "%🫛%requests%",
        "%requests%requests%",
        "begin%a%end",
        "%aa_b%",
        "%aa_b",
        "%aa_%",
        "%aa_雪%",
        "begin_pecial%",
        "a long overlap aaa雪b",
        "",
        "%",
    ] {
        let vector = match_literal_like(source, pattern, false, None).unwrap();
        let mut scratch = LikeScratch::default();
        for (row, text) in samples.iter().cycle().take(70).enumerate() {
            assert_eq!(
                vector.get_scalar(row),
                ScalarValue::Boolean(scratch.matches(text, pattern, None).unwrap()),
                "{text:?} LIKE {pattern:?}"
            );
        }
    }
}

#[test]
fn bulk_literal_like_handles_gaps_inline_slabs_reordering_and_nulls() {
    let texts = [
        "ends with letter a",
        "aa begins this line",
        "absent",
        "text 🫛 before end",
        "unrelated text row",
    ];
    let mut buffers = vec![Vec::new(), Vec::new()];
    let mut views = Vec::new();
    for (i, text) in texts.iter().enumerate() {
        if text.len() <= StringView::INLINE_MAX {
            views.push(StringView::new_inline(text.as_bytes()));
        } else {
            let b = usize::from(i >= 3);
            // The first 'aa' hit can straddle a gap. Its overlap at the beginning
            // of the next string must remain eligible.
            buffers[b].extend_from_slice(b"aa");
            views.push(
                StringView::try_new_out_of_line(text.as_bytes(), b as u32, buffers[b].len() as u32)
                    .unwrap(),
            );
            buffers[b].extend_from_slice(text.as_bytes());
        }
    }
    let order = [0, 1, 2, 3, 4, 1, 0, 4, 3];
    let views_buf = AlignedBuffer::from_slice(&order.map(|i| views[i]));
    let buffers_vec: Vec<StringBuffer> = buffers.into_iter().map(StringBuffer::from).collect();
    let nulls = Bitmap::from_bools(&[true, true, true, true, true, false, true, true, true]);
    let flat = Utf8FlatView {
        views: views_buf.as_slice(),
        buffers: &buffers_vec,
        nulls: Some(&nulls),
        is_ascii: false,
    };
    for pat in [
        "%aa%",
        "%a%line%",
        "text%🫛%end",
        "%aaa%",
        "%row%",
        "%line",
        "%🫛 before end",
        "%aa%aa%",
        "a%",
        "aa%",
        "text%",
        "text 🫛%",
        "text before%",
        "absent%",
        "absentx%",
        "%🫛%",
    ] {
        let result = match_literal_like(VectorView::Flat(flat), pat, false, None).unwrap();
        let active: Vec<_> = (0..order.len()).map(|i| i % 3 != 0).collect();
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&active));
        let masked = match_literal_like(VectorView::Flat(flat), pat, false, Some(&mask)).unwrap();
        let mut oracle = LikeScratch::default();
        for (row, &src) in order.iter().enumerate() {
            let expected = if row == 5 {
                ScalarValue::Null(DataType::Boolean)
            } else {
                ScalarValue::Boolean(oracle.matches(texts[src], pat, None).unwrap())
            };
            assert_eq!(result.get_scalar(row), expected, "row {row}, pattern {pat}");
            if active[row] {
                assert_eq!(masked.get_scalar(row), expected, "row {row}, pattern {pat}");
            } else {
                assert!(masked.is_null(row));
            }
        }
    }
}

#[test]
fn substring_search_restarts_at_row_boundaries() {
    let texts = [
        "long first value tes",
        "test appears in this value",
        "long third value tes",
        "together in the fourth value",
    ];
    let mut builder = StringViewBuilder::with_capacity(texts.len());
    for text in texts {
        builder.append_str(text);
    }
    let built = builder.finish();
    let flat = built.view::<Utf8Type>().unwrap();
    let matches = match_literal_like(VectorView::Flat(flat), "%test%", false, None).unwrap();
    for (i, text) in texts.iter().enumerate() {
        assert_eq!(
            matches.get_scalar(i),
            ScalarValue::Boolean(text.contains("test"))
        );
    }
}

#[test]
fn percent_separated_literals_agree_with_general_like() {
    let reg = FuncRegistry::get();
    let mut reference = LikeScratch::default();
    for pattern in [
        "a%a",
        "aa%aa",
        "a%%a%",
        "%a%%a",
        "%a%b%a%",
        "%猫%%雪",
        "猫%雪%",
    ] {
        for text in [
            "",
            "a",
            "aa",
            "aaa",
            "aaaa",
            "baab",
            "aba",
            "a雪b猫a",
            "猫雪",
            "猫🐈雪",
            "雪猫",
        ] {
            let got = reg
                .eval_scalar_func(
                    ScalarFunc::Like,
                    &[
                        ScalarValue::Utf8(text.to_owned()),
                        ScalarValue::Utf8(pattern.to_owned()),
                    ],
                    &DataType::Boolean,
                )
                .unwrap();
            assert_eq!(
                got,
                ScalarValue::Boolean(reference.matches(text, pattern, None).unwrap()),
                "{text:?} LIKE {pattern:?}"
            );
        }
    }
}

#[test]
fn compiled_like_matcher_and_string_functions_matrix_snapshot() {
    let reg = FuncRegistry::get();
    let mut report = String::new();

    // 1. CompiledLikeMatcher across exact, prefix, suffix, contains, wildcard, escape, lowercase
    //    (ILIKE)
    let samples = [
        ScalarValue::Utf8("Alpha_Beta%1".into()),
        ScalarValue::Utf8("Straße".into()),
        ScalarValue::Utf8("ΟΣ".into()),
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8(String::new()),
    ];
    let vec_in = Vector::from_scalars(&DataType::Utf8, &samples).unwrap();
    let dict_in = Vector::Dictionary(DictionaryVector {
        values: Arc::new(vec_in.to_flat()),
        indices: AlignedBuffer::from_slice(&[0, 1, 2, 3, 4, 0]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, true, true, false])),
    });
    let mask =
        SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false, true]));

    for (pat, esc, lower) in [
        ("alpha%", None, true),
        ("%strasse%", None, true),
        ("%ος", None, true),
        ("%!_%!%%", Some("!"), false),
        ("", None, false),
        ("%", None, false),
    ] {
        let matcher = CompiledLikeMatcher::try_new(pat, esc, lower).unwrap();
        if !pat.is_empty() && pat != "%" {
            assert!(matcher.approx_memory_bytes() > 0);
        }
        let flat_out = matcher.eval(&vec_in, None).unwrap();
        let dict_out = matcher.eval(&dict_in, Some(&mask)).unwrap();
        let const_out = matcher
            .eval(
                &Vector::new_constant(ScalarValue::Utf8("Alpha_Beta%1".into()), 2),
                None,
            )
            .unwrap();
        let flat_vals: Vec<_> = (0..flat_out.len())
            .map(|i| flat_out.get_scalar(i))
            .collect();
        let dict_vals: Vec<_> = (0..dict_out.len())
            .map(|i| dict_out.get_scalar(i))
            .collect();
        report.push_str(&format!(
            "LIKE(pat={pat:?}, esc={esc:?}, lower={lower}) flat={flat_vals:?} dict={dict_vals:?} const={:?}\n",
            const_out.get_scalar(0)
        ));
    }
    // Invalid escape strings (multi-char escape or trailing escape)
    assert!(CompiledLikeMatcher::try_new("a%", Some("!!"), false).is_none());
    assert!(CompiledLikeMatcher::try_new("a!", Some("!"), false).is_none());
    // Empty / Null / empty selection inputs for CompiledLikeMatcher
    let m = CompiledLikeMatcher::try_new("a%", None, false).unwrap();
    assert!(
        m.eval(&Vector::new_null(DataType::Null, 2), None)
            .unwrap()
            .is_null(0)
    );
    assert!(
        m.eval(&vec_in, Some(&SelectivityVector::empty(vec_in.len())))
            .unwrap()
            .is_null(0)
    );

    // 2. Mixed concat (Concat, ConcatStrict, ConcatWs) with Utf8, Int64, Binary, Variant, Null
    let c_str = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("hi".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("ok".into()),
        ],
    )
    .unwrap();
    let c_bin = Vector::from_scalars(
        &DataType::Binary,
        &[
            ScalarValue::Binary(vec![0xab, 0x0f]),
            ScalarValue::Binary(vec![0x01]),
            ScalarValue::Null(DataType::Binary),
        ],
    )
    .unwrap();
    let c_var = Vector::from_scalars(
        &DataType::Variant,
        &[
            ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":1}"#).unwrap()),
            ScalarValue::Variant(goose_ir::variant::parse_json("[1,2]").unwrap()),
            ScalarValue::Variant(goose_ir::variant::parse_json("true").unwrap()),
        ],
    )
    .unwrap();
    let c_int = Vector::new_constant(ScalarValue::Int64(42), 3);
    let sep = Vector::new_constant(ScalarValue::Utf8("-".into()), 3);

    let concat_out = reg
        .eval_scalar(
            ScalarFunc::Concat,
            &[&c_str, &c_bin, &c_var, &c_int],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let strict_out = reg
        .eval_scalar(
            ScalarFunc::ConcatStrict,
            &[&c_str, &c_bin],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let ws_out = reg
        .eval_scalar(
            ScalarFunc::ConcatWs,
            &[&sep, &c_str, &c_bin, &c_int],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    for i in 0..3 {
        report.push_str(&format!(
            "concat[{i}]: concat={:?} strict={:?} ws={:?}\n",
            concat_out.get_scalar(i),
            strict_out.get_scalar(i),
            ws_out.get_scalar(i),
        ));
    }

    // 3. String transforms & binary hex matrix: Trim/Ltrim/Rtrim, Lpad/Rpad, Repeat, Reverse,
    //    SplitPart, Hex/Unhex, StartsWith/EndsWith/Contains
    let s = |v: &str| ScalarValue::Utf8(v.to_owned());
    let scalar_cases: &[(&str, ScalarFunc, Vec<ScalarValue>, DataType)] = &[
        (
            "trim default",
            ScalarFunc::Trim,
            vec![s("  é  ")],
            DataType::Utf8,
        ),
        (
            "trim chars",
            ScalarFunc::Trim,
            vec![s("xxéyy"), s("xy")],
            DataType::Utf8,
        ),
        (
            "ltrim chars",
            ScalarFunc::Ltrim,
            vec![s("xxéxx"), s("x")],
            DataType::Utf8,
        ),
        (
            "rtrim chars",
            ScalarFunc::Rtrim,
            vec![s("xxéxx"), s("x")],
            DataType::Utf8,
        ),
        (
            "lpad unicode",
            ScalarFunc::Lpad,
            vec![s("雪"), ScalarValue::Int64(4), s("é!")],
            DataType::Utf8,
        ),
        (
            "rpad truncate",
            ScalarFunc::Rpad,
            vec![s("雪🦀é"), ScalarValue::Int64(2), s(".")],
            DataType::Utf8,
        ),
        (
            "lpad zero",
            ScalarFunc::Lpad,
            vec![s("abc"), ScalarValue::Int64(0), s("x")],
            DataType::Utf8,
        ),
        (
            "lpad negative",
            ScalarFunc::Lpad,
            vec![s("abc"), ScalarValue::Int64(-5), s("x")],
            DataType::Utf8,
        ),
        (
            "repeat unicode",
            ScalarFunc::Repeat,
            vec![s("雪"), ScalarValue::Int64(3)],
            DataType::Utf8,
        ),
        (
            "repeat zero",
            ScalarFunc::Repeat,
            vec![s("雪"), ScalarValue::Int64(0)],
            DataType::Utf8,
        ),
        (
            "repeat neg",
            ScalarFunc::Repeat,
            vec![s("雪"), ScalarValue::Int64(-1)],
            DataType::Utf8,
        ),
        (
            "reverse unicode",
            ScalarFunc::Reverse,
            vec![s("aé雪🦀")],
            DataType::Utf8,
        ),
        (
            "split_part pos",
            ScalarFunc::SplitPart,
            vec![s("a::é::雪"), s("::"), ScalarValue::Int64(2)],
            DataType::Utf8,
        ),
        (
            "split_part neg",
            ScalarFunc::SplitPart,
            vec![s("a::é::雪"), s("::"), ScalarValue::Int64(-1)],
            DataType::Utf8,
        ),
        (
            "split_part oob",
            ScalarFunc::SplitPart,
            vec![s("a::b"), s("::"), ScalarValue::Int64(5)],
            DataType::Utf8,
        ),
        (
            "split_part zero",
            ScalarFunc::SplitPart,
            vec![s("a::b"), s("::"), ScalarValue::Int64(0)],
            DataType::Utf8,
        ),
        (
            "starts_with",
            ScalarFunc::StartsWith,
            vec![s("雪🦀"), s("雪")],
            DataType::Boolean,
        ),
        (
            "ends_with",
            ScalarFunc::EndsWith,
            vec![s("雪🦀"), s("🦀")],
            DataType::Boolean,
        ),
        (
            "contains",
            ScalarFunc::Contains,
            vec![s("a雪b"), s("雪")],
            DataType::Boolean,
        ),
        (
            "hex i8",
            ScalarFunc::Hex,
            vec![ScalarValue::Int8(-1)],
            DataType::Utf8,
        ),
        (
            "hex i64",
            ScalarFunc::Hex,
            vec![ScalarValue::Int64(255)],
            DataType::Utf8,
        ),
        (
            "hex u64",
            ScalarFunc::Hex,
            vec![ScalarValue::UInt64(u64::MAX)],
            DataType::Utf8,
        ),
        (
            "hex binary",
            ScalarFunc::Hex,
            vec![ScalarValue::Binary(vec![0x00, 0xde, 0xad])],
            DataType::Utf8,
        ),
        (
            "unhex ok",
            ScalarFunc::Unhex,
            vec![s("00DeAd")],
            DataType::Binary,
        ),
        (
            "unhex odd err",
            ScalarFunc::Unhex,
            vec![s("abc")],
            DataType::Binary,
        ),
        (
            "unhex bad char err",
            ScalarFunc::Unhex,
            vec![s("zz")],
            DataType::Binary,
        ),
    ];
    for (label, func, args, out) in scalar_cases {
        let got = match reg.eval_scalar_func(*func, args, out) {
            Ok(v) => format!("Ok({v})"),
            Err(e) => format!("Err({:?})", e.code),
        };
        report.push_str(&format!("{label} => {got}\n"));
    }

    insta::assert_snapshot!("string_like_and_transforms_matrix", report);
}

#[test]
fn compiled_like_matcher_accounts_for_multi_literal_memory() {
    let two = CompiledLikeMatcher::try_new("%alpha%gamma%", None, false).unwrap();
    let middle = "beta_middle_segment_payload";
    let pattern = format!("%alpha%{middle}%gamma%");
    let three = CompiledLikeMatcher::try_new(&pattern, None, false).unwrap();
    assert!(
        three.approx_memory_bytes() >= two.approx_memory_bytes() + middle.len(),
        "multi-literal memory {} should include middle segment {} over {}",
        three.approx_memory_bytes(),
        middle.len(),
        two.approx_memory_bytes()
    );
    let input = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8(format!("xxalpha123{middle}456gammayy")),
            ScalarValue::Utf8("xxalpha123456gammayy".into()),
        ],
    )
    .unwrap();
    let out = three.eval(&input, None).unwrap();
    assert_eq!(out.get_scalar(0), ScalarValue::Boolean(true));
    assert_eq!(out.get_scalar(1), ScalarValue::Boolean(false));
}

#[test]
fn substring_left_right_trim_share_buffers_zero_copy_and_propagate_is_ascii() {
    let reg = FuncRegistry::get();
    let ascii_in = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("  0123456789abcdefghijklmno  ".into()),
            ScalarValue::Utf8("short".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let Vector::Flat(FlatVector::Utf8 {
        buffers: ascii_bufs,
        is_ascii: ascii_flag,
        ..
    }) = &ascii_in
    else {
        panic!("expected FlatVector::Utf8");
    };
    assert!(*ascii_flag);

    // Out-of-line SUBSTRING shares the exact input Arc<Vec<StringBuffer>> with zero payload copy.
    let sub_ool = reg
        .eval_scalar(
            ScalarFunc::Substring,
            &[
                &ascii_in,
                &Vector::new_constant(ScalarValue::Int64(3), 3),
                &Vector::new_constant(ScalarValue::Int64(20), 3),
            ],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let Vector::Flat(FlatVector::Utf8 {
        buffers: sub_bufs,
        is_ascii: sub_ascii,
        ..
    }) = &sub_ool
    else {
        panic!("expected FlatVector::Utf8");
    };
    assert!(Arc::ptr_eq(ascii_bufs, sub_bufs));
    assert!(*sub_ascii);
    assert_eq!(
        sub_ool.get_scalar(0),
        ScalarValue::Utf8("0123456789abcdefghij".into())
    );
    assert_eq!(sub_ool.get_scalar(1), ScalarValue::Utf8("ort".into()));
    assert!(sub_ool.is_null(2));

    // All-inline SUBSTRING drops parent buffer references completely.
    let sub_inline = reg
        .eval_scalar(
            ScalarFunc::Substring,
            &[
                &ascii_in,
                &Vector::new_constant(ScalarValue::Int64(3), 3),
                &Vector::new_constant(ScalarValue::Int64(5), 3),
            ],
            None,
            &DataType::Utf8,
            3,
        )
        .unwrap();
    let Vector::Flat(FlatVector::Utf8 {
        buffers: inline_bufs,
        is_ascii: inline_ascii,
        ..
    }) = &sub_inline
    else {
        panic!("expected FlatVector::Utf8");
    };
    assert!(inline_bufs.is_empty());
    assert!(*inline_ascii);
    assert_eq!(sub_inline.get_scalar(0), ScalarValue::Utf8("01234".into()));

    // Out-of-line LEFT, RIGHT, and TRIM also share parent buffers zero-copy.
    for (func, args, expected0) in [
        (
            ScalarFunc::Left,
            vec![&ascii_in, &Vector::new_constant(ScalarValue::Int64(18), 3)],
            "  0123456789abcdef",
        ),
        (
            ScalarFunc::Right,
            vec![&ascii_in, &Vector::new_constant(ScalarValue::Int64(18), 3)],
            "9abcdefghijklmno  ",
        ),
        (
            ScalarFunc::Trim,
            vec![&ascii_in],
            "0123456789abcdefghijklmno",
        ),
    ] {
        let out = reg
            .eval_scalar(func, &args, None, &DataType::Utf8, 3)
            .unwrap();
        let Vector::Flat(FlatVector::Utf8 {
            buffers, is_ascii, ..
        }) = &out
        else {
            panic!("expected FlatVector::Utf8");
        };
        assert!(
            Arc::ptr_eq(ascii_bufs, buffers),
            "{func:?} should share buffers"
        );
        assert!(*is_ascii);
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8(expected0.into()));
    }

    // Multi-byte UTF-8 input sets is_ascii = false, still shares buffers zero-copy, and slices by
    // Unicode scalar values rather than bytes.
    let unicode_in = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("αβγδεζηθικλμνξοπ".into()),
            ScalarValue::Utf8("plain_ascii_string_over_12".into()),
        ],
    )
    .unwrap();
    let Vector::Flat(FlatVector::Utf8 {
        buffers: uni_bufs,
        is_ascii: uni_flag,
        ..
    }) = &unicode_in
    else {
        panic!("expected FlatVector::Utf8");
    };
    assert!(!*uni_flag);
    let uni_sub = reg
        .eval_scalar(
            ScalarFunc::Substring,
            &[
                &unicode_in,
                &Vector::new_constant(ScalarValue::Int64(2), 2),
                &Vector::new_constant(ScalarValue::Int64(10), 2),
            ],
            None,
            &DataType::Utf8,
            2,
        )
        .unwrap();
    let Vector::Flat(FlatVector::Utf8 {
        buffers: uni_sub_bufs,
        is_ascii: uni_sub_flag,
        ..
    }) = &uni_sub
    else {
        panic!("expected FlatVector::Utf8");
    };
    assert!(Arc::ptr_eq(uni_bufs, uni_sub_bufs));
    assert!(!*uni_sub_flag);
    assert_eq!(
        uni_sub.get_scalar(0),
        ScalarValue::Utf8("βγδεζηθικλ".into())
    );
    assert_eq!(
        uni_sub.get_scalar(1),
        ScalarValue::Utf8("lain_ascii".into())
    );

    // LENGTH / UPPER / LOWER / STRPOS match across ASCII fast path and Unicode path.
    let ascii_len = reg
        .eval_scalar(ScalarFunc::Length, &[&ascii_in], None, &DataType::Int32, 3)
        .unwrap();
    assert_eq!(ascii_len.get_scalar(0), ScalarValue::Int32(29));
    assert_eq!(ascii_len.get_scalar(1), ScalarValue::Int32(5));
    assert!(ascii_len.is_null(2));

    let uni_len = reg
        .eval_scalar(
            ScalarFunc::Length,
            &[&unicode_in],
            None,
            &DataType::Int32,
            2,
        )
        .unwrap();
    assert_eq!(uni_len.get_scalar(0), ScalarValue::Int32(16));
    assert_eq!(uni_len.get_scalar(1), ScalarValue::Int32(26));

    let upper_ascii = reg
        .eval_scalar(ScalarFunc::Upper, &[&ascii_in], None, &DataType::Utf8, 3)
        .unwrap();
    assert_eq!(
        upper_ascii.get_scalar(0),
        ScalarValue::Utf8("  0123456789ABCDEFGHIJKLMNO  ".into())
    );
    assert_eq!(upper_ascii.get_scalar(1), ScalarValue::Utf8("SHORT".into()));

    // Direct-write N-ary ConcatStrict across 4 operands (ASCII + NULL + out-of-line).
    let p0 = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("alpha_".into()),
            ScalarValue::Utf8("x".into()),
        ],
    )
    .unwrap();
    let p1 = Vector::new_constant(ScalarValue::Utf8("beta_".into()), 2);
    let p2 = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("gamma_".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let p3 = Vector::new_constant(ScalarValue::Utf8("delta".into()), 2);
    let joined = reg
        .eval_scalar(
            ScalarFunc::ConcatStrict,
            &[&p0, &p1, &p2, &p3],
            None,
            &DataType::Utf8,
            2,
        )
        .unwrap();
    assert_eq!(
        joined.get_scalar(0),
        ScalarValue::Utf8("alpha_beta_gamma_delta".into())
    );
    assert!(joined.is_null(1));
}
