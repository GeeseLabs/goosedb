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

use nom::Parser;
use nom_rule::rule;

use super::NameRole;
use super::alter;
use super::catalog;
use super::exploratory;
use super::expr;
use super::ident;
use super::input::Grammar;
use super::input::Parsed;
use super::input::SyntaxError;
use super::input::comma1;
use super::input::match_text;
use super::input::spanned;
use super::input::token_if;
use super::name;
use super::name_token;
use super::query::query;
use super::query_start;
use super::relation;
use super::storage;
use super::word;
use crate::ExplainFormat;
use crate::ExplainOptions;
use crate::ast::CreateConflict;
use crate::ast::Ident;
use crate::ast::ObjectName;
use crate::ast::ParsedCreateView;
use crate::ast::Statement;
use crate::ast::UpdateAssignment;
use crate::lexer::Kind;

const ROW_WRITE: &str = "Row-level DELETE, UPDATE and MERGE are not supported; rewrite partitions or tables with INSERT OVERWRITE or CREATE OR REPLACE TABLE";
const TRANSACTION: &str =
    "Multi-statement transactions are not supported; each statement commits atomically";

pub(super) fn statement(i: Grammar<'_>) -> Parsed<'_, Statement> {
    match rule! {#explain | #statement_body}.parse(i) {
        Err(nom::Err::Error(error)) if error.at_start(i) => Err(nom::Err::Error(
            SyntaxError::message(i, "Expected a SQL statement"),
        )),
        result => result,
    }
}

fn explain(i: Grammar<'_>) -> Parsed<'_, Statement> {
    fn flags(mut i: Grammar<'_>) -> Parsed<'_, ExplainOptions> {
        let mut options = ExplainOptions::default();
        let mut has_format = false;
        while let Some(t) = i.peek() {
            let duplicate = if i.eat("ANALYZE") {
                std::mem::replace(&mut options.analyze, true)
            } else if i.eat("VERBOSE") {
                std::mem::replace(&mut options.verbose, true)
            } else if i.eat("FORMAT") {
                if !has_format {
                    options.format = if i.eat("TEXT") {
                        ExplainFormat::Text
                    } else if i.eat("JSON") {
                        ExplainFormat::Json
                    } else {
                        return Err(nom::Err::Failure(
                            i.error("Expected TEXT or JSON after FORMAT"),
                        ));
                    };
                }
                std::mem::replace(&mut has_format, true)
            } else {
                break;
            };
            if duplicate {
                return Err(nom::Err::Failure(SyntaxError::at_span(
                    t.span,
                    "Duplicate EXPLAIN option",
                )));
            }
        }
        Ok((i, options))
    }
    let (rest, (keyword, options, _, body)) =
        rule! {"EXPLAIN" ~ #flags ~ ^!"EXPLAIN" ~ ^#statement_body}.parse(i)?;
    Ok((
        rest,
        Statement::Explain {
            keyword: keyword.span,
            options,
            statement: Box::new(body),
        },
    ))
}

fn statement_body(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let exploratory = exploratory::statement;
    let select =
        rule! {&(#query_start | "(") ~ ^#query}.map(|(_, q)| Statement::Query(Box::new(q)));
    let catalog = catalog::command.map(|cmd| Statement::Catalog(Box::new(cmd)));
    let (create, copy, call) = (storage::create, storage::copy, storage::call);
    let (create_schema, drop_schema, alter) =
        (alter::create_schema, alter::drop_schema, alter::alter_table);
    rule! { #exploratory | #select | #catalog | #create_view | #drop_view | #create_schema | #drop_schema | #alter | #create | #copy | #call | #insert | #drop_table | #describe | #show | #delete | #update | #unsupported }.parse(i)
}

fn create_view(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let aliases = rule! {"(" ~ ^#comma1(ident,false) ~ ^")"}.map(|(_, v, _)| v);
    let options = storage::options;
    let body = spanned(query);
    let (rest, (_, replace, temp, _, absent, name, columns, props, _, (q, query_sql_span))) = rule! {
        "CREATE" ~ ("OR" ~ "REPLACE")? ~ ("TEMP" | "TEMPORARY")? ~ "VIEW"
        ~ ("IF" ~ ^"NOT" ~ ^"EXISTS")? ~ ^#name ~ #aliases? ~ ("WITH" ~ ^#options)? ~ ^"AS" ~ ^#body
    }
    .parse(i)?;
    let conflict = match (replace.is_some(), absent.as_ref()) {
        (true, Some((token, _, _))) => {
            return Err(nom::Err::Failure(SyntaxError::at_span(
                token.span,
                "CREATE VIEW cannot combine OR REPLACE and IF NOT EXISTS",
            )));
        }
        (true, None) => CreateConflict::Replace,
        (false, Some(_)) => CreateConflict::Ignore,
        (false, None) => CreateConflict::Error,
    };
    Ok((
        rest,
        Statement::CreateView(Box::new(ParsedCreateView {
            options: props.map(|(_, opts)| opts).unwrap_or_default(),
            name,
            columns,
            query: Box::new(q),
            query_sql_span,
            conflict,
            temporary: temp.is_some(),
        })),
    ))
}

fn drop_view(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (rest, (_, temp, _, exists, name)) =
        rule! {"DROP" ~ ("TEMP" | "TEMPORARY")? ~ "VIEW" ~ ("IF" ~ ^"EXISTS")? ~ ^#name}
            .parse(i)?;
    Ok((
        rest,
        Statement::DropView {
            name,
            temporary: temp.is_some(),
            if_exists: exists.is_some(),
        },
    ))
}

fn names(i: Grammar<'_>) -> Parsed<'_, Vec<ObjectName>> {
    comma1(name, true)(i)
}

fn insert(i: Grammar<'_>) -> Parsed<'_, Statement> {
    // A parenthesized query starts the source, whereas a name starts the optional column list.
    let query_start = rule! { "WITH" | "SELECT" | "VALUES" | "(" };
    let columns =
        rule! { "(" ~ !#query_start ~ #names ~ ^")" }.map(|(_, _, names, _)| (names, false));
    let by_name = rule! { "BY" ~ ^"NAME" }.map(|_| (Vec::new(), true));
    let target_cols = rule! { #by_name | #columns };
    let options = storage::options;
    let (rest, (_, mode, _, table, target_cols, props, source)) = rule! {
        "INSERT" ~ ^("INTO" | "OVERWRITE") ~ "TABLE"? ~ ^#name ~ #target_cols? ~ ("WITH" ~ #options)? ~ ^#query : "INSERT"
    }
    .parse(i)?;
    let (columns, by_name) = target_cols.unwrap_or_default();
    Ok((
        rest,
        Statement::Insert {
            options: props.map(|(_, opts)| opts).unwrap_or_default(),
            table,
            columns,
            by_name,
            source: Box::new(source),
            overwrite: mode.word("OVERWRITE"),
        },
    ))
}

fn opt_dml_alias(stop: &'static str) -> impl Fn(Grammar<'_>) -> Parsed<'_, Option<Ident>> {
    move |i| {
        if i.at("AS") {
            let (rest, (_, id)) = rule! { "AS" ~ ^#ident }.parse(i)?;
            return Ok((rest, Some(id)));
        }
        let implicit = name_token(NameRole::ImplicitAlias);
        if !i.at(stop)
            && let Ok((rest, (_, id))) = rule! { &#implicit ~ #ident }.parse(i)
        {
            return Ok((rest, Some(id)));
        }
        Ok((i, None))
    }
}

fn delete(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let alias = opt_dml_alias("WHERE");
    let (rest, (_, _, table, alias, selection)) = rule! {
        "DELETE" ~ "FROM"? ~ ^#name ~ #alias ~ ("WHERE" ~ ^#expr)? : "DELETE"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Delete {
            table,
            alias,
            selection: selection.map(|(_, e)| e),
        },
    ))
}

fn update(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let alias = opt_dml_alias("SET");
    let assignment = || {
        rule! { #name ~ ^"=" ~ ^#expr }.map(|(column, _, value)| UpdateAssignment { column, value })
    };
    let assignments = comma1(assignment(), false);
    let from_tables = comma1(relation::joined, false);
    let (rest, (_, table, alias, _, assignments, from, selection)) = rule! {
        "UPDATE" ~ ^#name ~ #alias ~ ^"SET" ~ ^#assignments ~ ("FROM" ~ ^#from_tables)? ~ ("WHERE" ~ ^#expr)? : "UPDATE"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Update {
            table,
            alias,
            assignments,
            from: from.map(|(_, tables)| tables).unwrap_or_default(),
            selection: selection.map(|(_, e)| e),
        },
    ))
}

fn drop_table(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (rest, (_, temporary, _, if_exists, names, purge)) = rule! {
        "DROP" ~ ("TEMP" | "TEMPORARY")? ~ ^"TABLE" ~ ("IF" ~ ^"EXISTS")? ~ ^#names ~ "PURGE"? : "DROP TABLE"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Drop {
            names,
            temporary: temporary.is_some(),
            if_exists: if_exists.is_some(),
            purge: purge.is_some(),
        },
    ))
}

fn describe(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let path = spanned(
        token_if(
            |t| t.kind == Kind::String && t.text.starts_with('\''),
            "Expected a quoted path",
        )
        .map(|t| t.value()),
    )
    .map(Statement::DescribeLocation);
    let named = name.map(Statement::Describe);
    rule! { ("DESCRIBE" | "DESC") ~ "TABLE"? ~ ^(#path | #named) }
        .map(|(_, _, statement)| statement)
        .parse(i)
}

fn show(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let views = rule! {"VIEWS"}.map(|_| Statement::ShowViews);
    let tables = rule! { "TABLES" }.map(|_| Statement::ShowTables);
    let columns = rule! { ("COLUMNS" | "FIELDS") ~ ^("FROM" | "IN") ~ ^#name }
        .map(|(_, _, n)| Statement::Describe(n));
    let other =
        rule! { #name ~ #word* }.map(|_| Statement::Unsupported("Unsupported SQL statement: SHOW"));
    rule! { "SHOW" ~ ^(#views | #tables | #columns | #other) }
        .map(|(_, s)| s)
        .parse(i)
}

fn unsupported(i: Grammar<'_>) -> Parsed<'_, Statement> {
    fn opt_alias(stop: &'static str) -> impl Fn(Grammar<'_>) -> Parsed<'_, ()> {
        move |i| {
            let alias = name_token(NameRole::ImplicitAlias);
            if let Ok((rest, _)) = rule! { "AS" ~ ^#alias }.parse(i) {
                return Ok((rest, ()));
            }
            if !i.at(stop)
                && let Ok((rest, _)) = name_token(NameRole::ImplicitAlias).parse(i)
            {
                return Ok((rest, ()));
            }
            Ok((i, ()))
        }
    }
    fn unsupported_merge(i: Grammar<'_>) -> Parsed<'_, &'static str> {
        let (mut rest, _) =
            rule! { "MERGE" ~ ^"INTO" ~ ^#name ~ #opt_alias("USING") ~ ^"USING" }.parse(i)?;
        while let Some(token) = rest.peek() {
            if token.text == ";" {
                break;
            }
            rest.pos += 1;
        }
        Ok((rest, ROW_WRITE))
    }
    let merge = unsupported_merge;
    let truncate = rule! { "TRUNCATE" ~ "TABLE"? ~ ^#name }.map(|_| {
        "TRUNCATE is not supported; replace the table with INSERT OVERWRITE or CREATE OR REPLACE TABLE"
    });
    let simple = rule! { ("BEGIN" | "COMMIT" | "ROLLBACK") ~ "TRANSACTION"? }.map(|_| TRANSACTION);
    let start = rule! { "START" ~ ^"TRANSACTION" }.map(|_| TRANSACTION);
    let savepoint = rule! { "SAVEPOINT" ~ ^#ident }.map(|_| TRANSACTION);
    let release = rule! { "RELEASE" ~ "SAVEPOINT"? ~ ^#ident }.map(|_| TRANSACTION);
    rule! { #merge | #truncate | #simple | #start | #savepoint | #release }
        .map(Statement::Unsupported)
        .parse(i)
}
