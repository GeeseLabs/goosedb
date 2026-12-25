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

use goose_sql::bind_named_literals_mapped;
use goose_sql::bind_positional_literals;
use goose_sql::max_positional_parameter;
use goose_sql::split_sql_statements;

#[test]
fn dollar_named_parameters_bind_while_colon_syntax_is_ignored() {
    let sql = "SELECT [$a, $b][1:stop], v[:stop], arr[(f($c)):stop], $d, :legacy";
    let bound = bind_named_literals_mapped(sql, |s| Ok(format!("bound_{s}")))
        .unwrap()
        .sql
        .into_owned();
    assert_eq!(
        bound,
        "SELECT [ bound_a ,  bound_b ][1:stop], v[:stop], arr[(f( bound_c )):stop],  bound_d , :legacy"
    );
    assert!(goose_sql::validate_sql_syntax("SELECT $a, $1").is_ok());
    assert!(goose_sql::validate_sql_syntax("SELECT :legacy").is_err());
}

#[test]
fn positional_literals_preserve_quoted_tokens_comments_and_adjacent_operators() {
    let sql = "SELECT '$0', \"$7\", $$x $8$$, $tag$$9$tag$, $1-$2 -- $99\n/* $9 /* $8 */ */ WHERE $2 = $2";
    assert_eq!(max_positional_parameter(sql).unwrap(), 2);
    let bound = bind_positional_literals(sql, |i| Ok(format!("-{i}"))).unwrap();
    assert_eq!(
        bound,
        "SELECT '$0', \"$7\", $$x $8$$, $tag$$9$tag$,  -1 - -2  -- $99\n/* $9 /* $8 */ */ WHERE  -2  =  -2 "
    );
    assert!(max_positional_parameter("SELECT $0").is_err());
    assert!(bind_positional_literals("SELECT $0", |_| Ok("42".into())).is_err());
}

#[test]
fn escape_string_literals_do_not_count_as_positional_parameters() {
    let script = r"SELECT E'it\'s ?; 中', E'line\nnext'; SELECT ?";
    let statements = split_sql_statements(script);
    assert_eq!(statements.len(), 2);
    assert_eq!(max_positional_parameter(&statements[0]).unwrap(), 0);
}
