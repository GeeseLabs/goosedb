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

use crate::ExplainFormat;
use crate::ExplainOptions;
use crate::ast::CreateConflict;
use crate::ast::Ident;
use crate::ast::MergeAction;
use crate::ast::MergeClause;
use crate::ast::ObjectName;
use crate::ast::ParsedCreateView;
use crate::ast::ShowStatement;
use crate::ast::Statement;
use crate::ast::UpdateAssignment;
use crate::lexer::Kind;
use crate::parser::NameRole;
use crate::parser::alter;
use crate::parser::catalog;
use crate::parser::exploratory;
use crate::parser::expr;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::SyntaxError;
use crate::parser::input::comma1;
use crate::parser::input::match_text;
use crate::parser::input::spanned;
use crate::parser::input::token_if;
use crate::parser::name;
use crate::parser::name_token;
use crate::parser::query::query;
use crate::parser::query_start;
use crate::parser::relation;
use crate::parser::storage;

const TRANSACTION: &str =
    "Multi-statement transactions are not supported; each statement commits atomically";

pub(crate) fn statement(i: Grammar<'_>) -> Parsed<'_, Statement> {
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
        rule! {&(#query_start | "(") ~ ^#query ~ #postfix_insert?}.map(|(_, q, ins)| match ins {
            Some((table, columns)) => Statement::Insert {
                options: Vec::new(),
                table,
                columns,
                by_name: false,
                source: Box::new(q),
                overwrite: false,
            },
            None => Statement::Query(Box::new(q)),
        });
    let catalog = catalog::command.map(|cmd| Statement::Catalog(Box::new(cmd)));
    let (create, copy, call) = (storage::create, storage::copy, storage::call);
    let (create_schema, drop_schema, alter) =
        (alter::create_schema, alter::drop_schema, alter::alter_table);
    rule! { #exploratory | #select | #catalog | #create_view | #drop_view | #create_schema | #drop_schema | #alter | #create | #copy | #call | #insert | #drop_table | #describe | #show | #delete | #update | #merge | #truncate_table | #unsupported }.parse(i)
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

fn postfix_insert(i: Grammar<'_>) -> Parsed<'_, (ObjectName, Vec<ObjectName>)> {
    let columns = rule! { "(" ~ ^#names ~ ^")" }.map(|(_, cols, _)| cols);
    rule! { "INSERT" ~ "INTO" ~ "TABLE"? ~ ^#name ~ #columns? }
        .map(|(_, _, _, table, columns)| (table, columns.unwrap_or_default()))
        .parse(i)
}

fn insert(i: Grammar<'_>) -> Parsed<'_, Statement> {
    // A parenthesized query starts the source, whereas a name starts the optional column list.
    let source_start = rule! { #query_start | "(" };
    let columns =
        rule! { "(" ~ !#source_start ~ #names ~ ^")" }.map(|(_, _, names, _)| (names, false));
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

fn merge_clause(i: Grammar<'_>) -> Parsed<'_, MergeClause> {
    let assignment = || {
        rule! { #name ~ ^"=" ~ ^#expr }.map(|(column, _, value)| UpdateAssignment { column, value })
    };
    let (rest, (_, not_tok, _)) = rule! { "WHEN" ~ "NOT"? ~ ^"MATCHED" }.parse(i)?;
    let matched = not_tok.is_none();
    let rest = if !matched {
        if let Ok((after_by, _)) = rule! { "BY" }.parse(rest) {
            if let Ok((after_target, _)) = rule! { "TARGET" }.parse(after_by) {
                after_target
            } else if rule! { "SOURCE" }.parse(after_by).is_ok() {
                return Err(nom::Err::Failure(
                    after_by.error("MERGE WHEN NOT MATCHED BY SOURCE is not supported"),
                ));
            } else {
                return Err(nom::Err::Failure(
                    after_by.error("Expected TARGET after WHEN NOT MATCHED BY"),
                ));
            }
        } else {
            rest
        }
    } else {
        rest
    };
    let (rest, cond) = rule! { ("AND" ~ ^#expr)? }.parse(rest)?;
    let (rest, _) = rule! { ^"THEN" }.parse(rest)?;
    let (rest, action) = if matched {
        let upd = rule! { "UPDATE" ~ ^"SET" ~ ^#comma1(assignment(), false) }
            .map(|(_, _, assignments)| MergeAction::Update(assignments));
        let del = rule! { "DELETE" }.map(|_| MergeAction::Delete);
        rule! { ^(#upd | #del) }.parse(rest)?
    } else {
        let col_list = rule! { "(" ~ ^#comma1(name, false) ~ ^")" }.map(|(_, cols, _)| cols);
        let vals = rule! { "(" ~ ^#comma1(expr, false) ~ ^")" }.map(|(_, vs, _)| vs);
        let ins =
            rule! { "INSERT" ~ #col_list? ~ ^"VALUES" ~ ^#vals }.map(|(_, columns, _, values)| {
                MergeAction::Insert {
                    columns: columns.unwrap_or_default(),
                    values,
                }
            });
        rule! { ^#ins }.parse(rest)?
    };
    Ok((
        rest,
        MergeClause {
            matched,
            condition: cond.map(|(_, e)| e),
            action,
        },
    ))
}

fn merge(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let alias = opt_dml_alias("USING");
    let (rest, (_, _, table, alias, _, source, _, on, first_clause, mut more_clauses)) = rule! {
        "MERGE" ~ "INTO"? ~ ^#name ~ #alias ~ ^"USING" ~ ^#relation::single ~ ^"ON" ~ ^#expr ~ ^#merge_clause ~ #merge_clause* : "MERGE"
    }
    .parse(i)?;
    let mut clauses = Vec::with_capacity(1 + more_clauses.len());
    clauses.push(first_clause);
    clauses.append(&mut more_clauses);
    Ok((
        rest,
        Statement::Merge {
            table,
            alias,
            source: Box::new(source),
            on,
            clauses,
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
    fn relation_target(i: Grammar<'_>) -> Parsed<'_, Statement> {
        let path = spanned(
            token_if(
                |t| t.kind == Kind::String && t.text.starts_with('\''),
                "Expected a quoted path",
            )
            .map(|t| t.value()),
        )
        .map(Statement::DescribeLocation);
        let named = name.map(Statement::Describe);
        rule! { #path | #named }.parse(i)
    }
    let table_target = rule! { "TABLE" ~ ^#relation_target }.map(|(_, s)| s);
    let query_target = rule! { &(#query_start | "(") ~ ^#query }
        .map(|(_, q)| Statement::DescribeQuery(Box::new(q)));
    rule! { ("DESCRIBE" | "DESC") ~ ^(#table_target | #query_target | #relation_target) }
        .map(|(_, statement)| statement)
        .parse(i)
}

fn truncate_table(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (rest, (_, _, if_exists, name)) = rule! {
        "TRUNCATE" ~ "TABLE"? ~ ("IF" ~ ^"EXISTS")? ~ ^#name : "TRUNCATE TABLE"
    }
    .parse(i)?;
    Ok((
        rest,
        Statement::Truncate {
            name,
            if_exists: if_exists.is_some(),
        },
    ))
}

fn show(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let scope = || {
        rule! { ("FROM" | "IN") ~ ^#ident ~ ("." ~ ^#ident)* }.map(|(_, catalog, rest)| {
            (
                Some(catalog),
                rest.into_iter()
                    .map(|(_, schema)| schema)
                    .collect::<Vec<_>>(),
            )
        })
    };
    let catalogs = rule! { "CATALOGS" }.map(|_| ShowStatement::Catalogs);
    let schemas = rule! { "SCHEMAS" ~ (("FROM" | "IN") ~ ^#ident)? }.map(|(_, catalog)| {
        ShowStatement::Schemas {
            catalog: catalog.map(|(_, catalog)| catalog),
        }
    });
    let tables = rule! { "TABLES" ~ #scope()? }.map(|(_, scope)| {
        let (catalog, schema) = scope.unwrap_or_default();
        ShowStatement::Tables { catalog, schema }
    });
    let views = rule! { "VIEWS" ~ #scope()? }.map(|(_, scope)| {
        let (catalog, schema) = scope.unwrap_or_default();
        ShowStatement::Views { catalog, schema }
    });
    let properties = rule! { "PROPERTIES" ~ ^("FROM" | "IN") ~ ^#name }
        .map(|(_, _, relation)| ShowStatement::Properties(relation));
    let settings = rule! { "SETTINGS" }.map(|_| ShowStatement::Settings);
    let (rest, _) = match_text("SHOW")(i)?;
    match rule! { #catalogs | #schemas | #tables | #views | #properties | #settings }.parse(rest) {
        Ok((rest, statement)) => return Ok((rest, Statement::Show(statement))),
        Err(nom::Err::Error(_)) => {}
        Err(error) => return Err(error),
    }
    let message = match rest.peek() {
        Some(t) if t.word("DATABASES") => "SHOW DATABASES is not supported; use SHOW CATALOGS",
        Some(t) if t.word("COLUMNS") || t.word("FIELDS") => {
            "SHOW COLUMNS is not supported; use DESCRIBE <relation>"
        }
        Some(t) if t.word("SANDBOX") => {
            "SHOW SANDBOX is not supported; use SHOW SETTINGS or SELECT * FROM system.settings"
        }
        _ => {
            "Unsupported SHOW statement; use SHOW CATALOGS, SHOW SCHEMAS, SHOW TABLES, SHOW VIEWS, SHOW PROPERTIES FROM <relation>, or SHOW SETTINGS (session settings are listed by SHOW SETTINGS and system.settings)"
        }
    };
    Err(nom::Err::Failure(rest.error(message)))
}

fn unsupported(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let simple = rule! { ("BEGIN" | "COMMIT" | "ROLLBACK") ~ "TRANSACTION"? }.map(|_| TRANSACTION);
    let start = rule! { "START" ~ ^"TRANSACTION" }.map(|_| TRANSACTION);
    let savepoint = rule! { "SAVEPOINT" ~ ^#ident }.map(|_| TRANSACTION);
    let release = rule! { "RELEASE" ~ "SAVEPOINT"? ~ ^#ident }.map(|_| TRANSACTION);
    rule! { #simple | #start | #savepoint | #release }
        .map(Statement::Unsupported)
        .parse(i)
}
