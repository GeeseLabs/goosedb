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

//! SQL keyword/function vocabularies, lightweight lexical tokenizer, and bracket matching.

pub(crate) const KEYWORDS: &[&str] = &[
    "AGGREGATE",
    "ALTER",
    "ANALYZE",
    "AND",
    "AS",
    "ASC",
    "MOUNT",
    "BETWEEN",
    "BY",
    "CALL",
    "CASE",
    "CAST",
    "COPY",
    "CREATE",
    "CROSS",
    "DELETE",
    "DESC",
    "DESCRIBE",
    "UNMOUNT",
    "DISTINCT",
    "DROP",
    "ELSE",
    "END",
    "EXCEPT",
    "EXISTS",
    "EXPLAIN",
    "FALSE",
    "FETCH",
    "FILTER",
    "FIRST",
    "FROM",
    "FULL",
    "GROUP",
    "HAVING",
    "ILIKE",
    "IN",
    "INNER",
    "INSERT",
    "INTERSECT",
    "INTO",
    "IS",
    "JOIN",
    "LAST",
    "LEFT",
    "LIKE",
    "LIMIT",
    "NOT",
    "NULL",
    "NULLS",
    "OFFSET",
    "ON",
    "OPTIMIZE",
    "OR",
    "ORDER",
    "OUTER",
    "OVER",
    "PARTITION",
    "QUALIFY",
    "RENAME",
    "REPLACE",
    "RIGHT",
    "ROWS",
    "SAMPLE",
    "SELECT",
    "SET",
    "SHOW",
    "SUMMARIZE",
    "TABLE",
    "TABLES",
    "THEN",
    "TRUE",
    "TRY_CAST",
    "UNION",
    "UNNEST",
    "UPDATE",
    "USE",
    "USING",
    "VALUES",
    "WHEN",
    "WHERE",
    "WINDOW",
    "WITH",
    "WITHIN",
];

pub(crate) const FUNCTIONS: &[&str] = &[
    "ABS",
    "ANY_VALUE",
    "APPROX_COUNT_DISTINCT",
    "ARG_MAX",
    "ARG_MIN",
    "ARRAY_AGG",
    "ARRAY_LENGTH",
    "AVG",
    "BOOL_AND",
    "BOOL_OR",
    "CEIL",
    "CEILING",
    "COALESCE",
    "CONCAT",
    "CONCAT_WS",
    "CONTAINS",
    "COUNT",
    "COUNT_DISTINCT",
    "CURRENT_DATE",
    "CURRENT_TIMESTAMP",
    "DATEADD",
    "DATE_DIFF",
    "DATE_PART",
    "DATE_TRUNC",
    "DENSE_RANK",
    "ENDS_WITH",
    "EXTRACT",
    "FIRST_VALUE",
    "FLOOR",
    "GENERATE_SERIES",
    "GREATEST",
    "HEX",
    "LAG",
    "LAST_VALUE",
    "LEAD",
    "LEAST",
    "LENGTH",
    "LOAD_SAMPLE",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAX",
    "MEDIAN",
    "MIN",
    "NOW",
    "NULLIF",
    "OCTET_LENGTH",
    "PARSE_JSON",
    "PERCENTILE_CONT",
    "POWER",
    "RANGE",
    "RANK",
    "READ_GOOSE",
    "READ_CSV",
    "READ_ICEBERG",
    "READ_JSONL",
    "READ_PARQUET",
    "READ_TSV",
    "REGEXP_EXTRACT",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "ROUND",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SAMPLE",
    "SAMPLE_DATASETS",
    "SAMPLE_QUERIES",
    "SAMPLE_QUERY",
    "SPLIT_PART",
    "SQRT",
    "STARTS_WITH",
    "STDDEV_SAMP",
    "STRFTIME",
    "STRPOS",
    "STRPTIME",
    "STRING_AGG",
    "SUBSTRING",
    "SUM",
    "TRIM",
    "TRY_STRPTIME",
    "UNHEX",
    "UPPER",
];

pub(crate) const TABLE_FUNCTIONS: &[&str] = &[
    "READ_PARQUET",
    "READ_CSV",
    "READ_JSON",
    "READ_AVRO",
    "READ_GOOSE",
    "READ_ICEBERG",
    "GENERATE_SERIES",
    "RANGE",
    "SAMPLE",
    "SAMPLE_QUERIES",
    "SAMPLE_DATASETS",
];

pub(crate) fn is_keyword(word: &str) -> bool {
    KEYWORDS.iter().any(|kw| word.eq_ignore_ascii_case(kw))
}

pub(crate) fn is_function(word: &str) -> bool {
    FUNCTIONS.iter().any(|f| word.eq_ignore_ascii_case(f))
        || TABLE_FUNCTIONS.iter().any(|f| word.eq_ignore_ascii_case(f))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Token {
    Word,
    Number,
    String,
    OpenString,
    Comment,
    Other,
}

pub(crate) fn tokens(input: &str) -> impl Iterator<Item = (usize, usize, Token)> + '_ {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let start = pos;
        let rest = input.get(pos..)?.as_bytes();
        let first = *rest.first()?;
        let (len, token) = if rest.starts_with(b"--") {
            (
                rest.iter()
                    .position(|&b| matches!(b, b'\n' | b'\r'))
                    .unwrap_or(rest.len()),
                Token::Comment,
            )
        } else if rest.starts_with(b"/*") {
            let mut depth = 1;
            let mut i = 2;
            while i + 1 < rest.len() && depth > 0 {
                match &rest[i..i + 2] {
                    b"/*" => {
                        depth += 1;
                        i += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            (if depth == 0 { i } else { rest.len() }, Token::Comment)
        } else if matches!(first, b'\'' | b'"' | b'`') {
            let mut i = 1;
            let mut token = Token::OpenString;
            while i < rest.len() {
                if rest[i] == first {
                    if rest.get(i + 1) == Some(&first) {
                        i += 2;
                        continue;
                    }
                    token = Token::String;
                    i += 1;
                    break;
                }
                i += 1;
            }
            (i, token)
        } else if first.is_ascii_digit() {
            (
                rest.iter()
                    .take_while(|b| b.is_ascii_digit() || **b == b'.')
                    .count(),
                Token::Number,
            )
        } else if input[pos..].starts_with(|ch: char| ch.is_alphanumeric() || ch == '_') {
            let end = input[pos..].find(|ch: char| !ch.is_alphanumeric() && ch != '_');
            (end.unwrap_or(rest.len()), Token::Word)
        } else {
            (input[pos..].chars().next()?.len_utf8(), Token::Other)
        };
        pos += len;
        Some((start, pos, token))
    })
}

pub fn first_sql_word(input: &str) -> Option<&str> {
    let (start, end, token) = tokens(input).find(|&(start, end, token)| {
        token != Token::Comment && !input[start..end].trim().is_empty()
    })?;
    (token == Token::Word).then(|| &input[start..end])
}

pub(crate) fn bracket_pair(line: &str, cursor: usize) -> Option<(usize, usize)> {
    let brackets = b"()[]{}";
    let focus = [Some(cursor), cursor.checked_sub(1)]
        .into_iter()
        .flatten()
        .find(|&pos| {
            line.as_bytes()
                .get(pos)
                .is_some_and(|b| brackets.contains(b))
        })?;
    let mut stack = Vec::new();
    for (start, end, token) in tokens(line) {
        if token != Token::Other || end != start + 1 {
            continue;
        }
        let byte = line.as_bytes()[start];
        if let Some(kind) = brackets.iter().position(|b| *b == byte) {
            if kind % 2 == 0 {
                stack.push((kind, start));
            } else if let Some((open, at)) = stack.pop()
                && kind == open + 1
                && (at == focus || start == focus)
            {
                return Some((at, start));
            }
        }
    }
    None
}
