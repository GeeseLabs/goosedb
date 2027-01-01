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

//! Single source of truth for SQL keyword roles: expression reservation,
//! implicit-alias disambiguation, clause-list termination, pipeline clause starts,
//! and parser typo suggestions.

/// Rejected as a bare expression identifier.
pub(crate) const EXPR_RESERVED: u8 = 1 << 0;
/// Rejected as an implicit (without `AS`) projection or table alias.
pub(crate) const ALIAS_RESERVED: u8 = 1 << 1;
/// Ends a comma-separated clause list when preceded by a trailing comma.
pub(crate) const CLAUSE_LIST_END: u8 = 1 << 2;
/// Unconditionally starts a `FROM`-first pipeline clause (excludes context-sensitive
/// `WINDOW` and `SAMPLE`).
pub(crate) const SCOPE_CLAUSE_START: u8 = 1 << 3;
/// Candidate keyword for parser "did you mean" spelling suggestions.
pub(crate) const SUGGESTABLE: u8 = 1 << 4;

const E: u8 = EXPR_RESERVED;
const A: u8 = ALIAS_RESERVED;
const C: u8 = CLAUSE_LIST_END;
const P: u8 = SCOPE_CLAUSE_START;
const S: u8 = SUGGESTABLE;

/// Strictly sorted uppercase ASCII keyword table.
pub(crate) const KEYWORDS: &[(&str, u8)] = &[
    ("AGGREGATE", A | P | S),
    ("ALL", A),
    ("ALTER", S),
    ("ANALYZE", S),
    ("AND", S),
    ("ANTI", A | P),
    ("AS", E | A | S),
    ("ASC", A | S),
    ("ASOF", A | P),
    ("ATTACH", S),
    ("BETWEEN", S),
    ("BY", S),
    ("CALL", S),
    ("CASE", S),
    ("CAST", S),
    ("CATALOG", S),
    ("CLUSTER", A),
    ("CONNECT", A),
    ("COPY", S),
    ("CREATE", S),
    ("CROSS", A | P | S),
    ("DATABASE", S),
    ("DELETE", S),
    ("DESC", A | S),
    ("DESCRIBE", S),
    ("DETACH", S),
    ("DISTINCT", E | A | C | P | S),
    ("DISTRIBUTE", A),
    ("DROP", S),
    ("ELSE", E | A | S),
    ("END", A | S),
    ("EXCEPT", E | A | C | P | S),
    ("EXCLUDE", A),
    ("EXISTS", S),
    ("EXPLAIN", S),
    ("FETCH", A | P | S),
    ("FILTER", A | S),
    ("FIRST", S),
    ("FOR", A),
    ("FORMAT", A | S),
    ("FROM", E | A | C | S),
    ("FULL", A | P | S),
    ("GROUP", E | A | C | P | S),
    ("HAVING", E | A | C | S),
    ("ILIKE", S),
    ("IN", S),
    ("INCLUDE", A),
    ("INNER", A | P | S),
    ("INSERT", A | S),
    ("INTERSECT", E | A | C | P | S),
    ("INTERVAL", E),
    ("INTO", A | S),
    ("JOIN", E | A | P | S),
    ("LAST", S),
    ("LATERAL", A),
    ("LEFT", A | P | S),
    ("LIKE", S),
    ("LIMIT", E | A | C | P | S),
    ("MATCH_CONDITION", A),
    ("NATURAL", A | P),
    ("NOT", S),
    ("NULLS", A | S),
    ("OFFSET", A | C | P | S),
    ("ON", A | S),
    ("OPTIMIZE", S),
    ("OR", S),
    ("ORDER", E | A | C | P | S),
    ("OUTER", S),
    ("OVER", E | A | S),
    ("PARTITION", A | S),
    ("PIVOT", A | S),
    ("PREWHERE", A),
    ("QUALIFY", A | C | S),
    ("RECURSIVE", S),
    ("RENAME", A | S),
    ("REPEATABLE", A),
    ("REPLACE", A | S),
    ("RESET", S),
    ("RETURNING", A),
    ("RIGHT", A | P | S),
    ("SAMPLE", S),
    ("SCHEMA", S),
    ("SELECT", E | A | C | P | S),
    ("SEMI", A | P),
    ("SET", S),
    ("SETTINGS", A | S),
    ("SHOW", S),
    ("SORT", A),
    ("SUMMARIZE", A | P | S),
    ("TABLE", S),
    ("TABLESAMPLE", A | P),
    ("THEN", E | A | S),
    ("TRY_CAST", S),
    ("UNION", E | A | C | P | S),
    ("UNPIVOT", A | S),
    ("UPDATE", S),
    ("USE", S),
    ("USING", A | S),
    ("VALUES", S),
    ("VERBOSE", S),
    ("VIEW", S),
    ("WHEN", E | A | S),
    ("WHERE", E | A | C | P | S),
    ("WINDOW", E | A | C | S),
    ("WITH", E | A | S),
    ("WITHIN", A | P | S),
];

/// Returns the role bitmask for an unquoted SQL word, or `0` if not in [`KEYWORDS`].
pub(crate) fn flags(word: &str) -> u8 {
    let bytes = word.as_bytes();
    let mut buf = [0u8; 24];
    if bytes.is_empty() || bytes.len() > buf.len() || !bytes.is_ascii() {
        return 0;
    }
    for (dst, &src) in buf.iter_mut().zip(bytes) {
        *dst = src.to_ascii_uppercase();
    }
    let key = &buf[..bytes.len()];
    match KEYWORDS.binary_search_by_key(&key, |(kw, _)| kw.as_bytes()) {
        Ok(idx) => KEYWORDS[idx].1,
        Err(_) => 0,
    }
}

pub(crate) fn has_flag(word: &str, flag: u8) -> bool {
    (flags(word) & flag) != 0
}

pub(crate) fn suggestable_keywords() -> impl Iterator<Item = &'static str> {
    KEYWORDS
        .iter()
        .filter(|(_, f)| (*f & SUGGESTABLE) != 0)
        .map(|(kw, _)| *kw)
}

const _: () = {
    let mut i = 0;
    while i < KEYWORDS.len() {
        let (kw, mask) = KEYWORDS[i];
        let bytes = kw.as_bytes();
        assert!(!bytes.is_empty() && bytes.len() <= 24);
        assert!(mask != 0);
        let mut j = 0;
        while j < bytes.len() {
            let b = bytes[j];
            assert!(b.is_ascii_uppercase() || b == b'_');
            j += 1;
        }
        if i > 0 {
            let prev = KEYWORDS[i - 1].0.as_bytes();
            let mut k = 0;
            let min_len = if prev.len() < bytes.len() {
                prev.len()
            } else {
                bytes.len()
            };
            let mut ordered = false;
            let mut decided = false;
            while k < min_len {
                if prev[k] != bytes[k] {
                    ordered = prev[k] < bytes[k];
                    decided = true;
                    break;
                }
                k += 1;
            }
            assert!(if decided {
                ordered
            } else {
                prev.len() < bytes.len()
            });
        }
        i += 1;
    }
};
