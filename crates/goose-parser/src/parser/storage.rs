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

use crate::SourceSpan;
use crate::ast::ColumnDef;
use crate::ast::ColumnOverride;
use crate::ast::ColumnSetting;
use crate::ast::CopySource;
use crate::ast::CreateConflict;
use crate::ast::CreateSource;
use crate::ast::ExprKind;
use crate::ast::Ident;
use crate::ast::OptionAtom;
use crate::ast::OptionValue;
use crate::ast::OrderByExpr;
use crate::ast::ParsedCopy;
use crate::ast::ParsedCopyFrom;
use crate::ast::ParsedCreate;
use crate::ast::PartitionExpr;
use crate::ast::PartitionTransform;
use crate::ast::SampleArgument;
use crate::ast::SampleCall;
use crate::ast::SampleProcedure;
use crate::ast::SqlOption;
use crate::ast::Statement;
use crate::ast::Value;
use crate::ast::ValueWithSpan;
use crate::lexer::Kind;
use crate::lexer::Token;
use crate::parser::expr;
use crate::parser::expression;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::SyntaxError;
use crate::parser::input::comma1;
use crate::parser::input::enclosed_list;
use crate::parser::input::match_text;
use crate::parser::input::spanned;
use crate::parser::input::token_if;
use crate::parser::name;
use crate::parser::query;
use crate::parser::relation;
use crate::parser::word;

fn number(i: Grammar<'_>) -> Parsed<'_, Token<'_>> {
    token_if(|t| t.kind == Kind::Number, "Expected a number")(i)
}
pub(crate) fn string(i: Grammar<'_>) -> Parsed<'_, String> {
    token_if(Token::is_option_string, "Expected a quoted string")
        .map(|t| t.value())
        .parse(i)
}
fn string_atom(i: Grammar<'_>) -> Parsed<'_, OptionAtom> {
    token_if(Token::is_option_string, "Expected a quoted string")
        .map(OptionAtom::string)
        .parse(i)
}
fn atom(i: Grammar<'_>) -> Parsed<'_, OptionAtom> {
    let num = number.map(|n| OptionAtom::Number(n.value()));
    let id = ident.map(OptionAtom::Identifier);
    rule! {#string_atom | #num | #id}.parse(i)
}
fn value(i: Grammar<'_>) -> Parsed<'_, OptionValue> {
    let list = enclosed_list("(", ")", atom, true).map(OptionValue::List);
    let scalar = atom.map(OptionValue::Scalar);
    rule! {#list | #scalar}.parse(i)
}
fn sample_argument(i: Grammar<'_>) -> Parsed<'_, SampleArgument> {
    let name = rule! {#word ~ ("=" | "=>")}.map(|(t, _)| t.value());
    let parens = enclosed_list("(", ")", atom, false);
    let array = enclosed_list("[", "]", atom, false);
    let named_array =
        rule! {"ARRAY" ~ &"[" ~ ^#enclosed_list("[","]",atom,false)}.map(|(_, _, v)| v);
    let list = rule! {#parens | #named_array | #array}.map(OptionValue::List);
    let signed = rule! {("+" | "-") ~ ^#number}.map(|(s, n)| {
        OptionValue::Scalar(OptionAtom::Number(if s.text == "-" {
            format!("-{}", n.value())
        } else {
            n.value()
        }))
    });
    let scalar = atom.map(OptionValue::Scalar);
    spanned(rule! {#name? ~ (#list | #signed | #scalar)})
        .map(|((name, value), span)| SampleArgument { name, value, span })
        .parse(i)
}
pub(crate) fn call(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let load = rule! {"LOAD_SAMPLE"}.map(|_| SampleProcedure::LoadSample);
    let query = rule! {"SAMPLE_QUERY"}.map(|_| SampleProcedure::SampleQuery);
    let args = spanned(enclosed_list("(", ")", sample_argument, false));
    rule! {"CALL" ~ ^(#load | #query) ~ ^#args : "CALL"}
        .map(|(_, procedure, (arguments, arguments_span))| {
            Statement::Sample(SampleCall {
                procedure,
                arguments,
                arguments_span,
            })
        })
        .parse(i)
}

fn option(i: Grammar<'_>) -> Parsed<'_, SqlOption> {
    let id = ident.map(|id| id.value);
    let key = rule! {#string | #id};
    let suffix = rule! {"." ~ ^#ident}.map(|(_, id)| id);
    let partition = rule! {"PARTITION" ~ "BY"}.map(|_| ("partition_by".to_owned(), None));
    let cluster = rule! {"CLUSTER" ~ "BY"}.map(|_| ("cluster_by".to_owned(), None));
    let name = rule! {#key ~ #suffix?};
    let assigned = rule! {"=" ~ ^#value}.map(|(_, v)| v);
    let flag = rule! {&("," | ")")}.map(|_| OptionValue::Flag);
    spanned(rule! {(#partition | #cluster | #name) ~ ^(#assigned | #flag | #value)})
        .map(|(((key, member), value), span)| SqlOption {
            key,
            member,
            value,
            span,
        })
        .parse(i)
}
pub(crate) fn options(i: Grammar<'_>) -> Parsed<'_, Vec<SqlOption>> {
    enclosed_list("(", ")", option, true)(i)
}

/// Optional trailing `WITH (...)` options of `COPY` and `OPTIMIZE`. A bare parenthesized
/// list is rejected so every statement spells options the same way.
pub(crate) fn with_options(i: Grammar<'_>) -> Parsed<'_, Vec<SqlOption>> {
    if i.at("(") {
        return Err(nom::Err::Failure(
            i.error("Specify options with WITH (...)"),
        ));
    }
    rule! {("WITH" ~ ^#options)?}
        .map(|opts| opts.map(|(_, opts)| opts).unwrap_or_default())
        .parse(i)
}

pub(crate) fn copy(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let query = query::query;
    let subquery = rule! {"(" ~ ^#query ~ ^")"}.map(|(_, q, _)| CopySource::Query(Box::new(q)));
    let table = name.map(CopySource::Table);
    let source = rule! {#subquery | #table};
    let opts = || with_options;
    let path = || spanned(string);
    let from = rule! {#name ~ "FROM" ~ ^#path() ~ #opts()}.map(|(name, _, location, options)| {
        Statement::CopyFrom(Box::new(ParsedCopyFrom {
            name,
            location,
            options,
        }))
    });
    let to =
        rule! {#source ~ ^"TO" ~ ^#path() ~ #opts()}.map(|(source, _, target_path, options)| {
            Statement::Copy(Box::new(ParsedCopy {
                source,
                target_path,
                options,
            }))
        });
    rule! {"COPY" ~ ^(#from | #to) : "COPY"}
        .map(|(_, v)| v)
        .parse(i)
}
type Column = (ColumnDef, Vec<ColumnOverride>);
enum ColumnSuffix {
    Nullable(bool, SourceSpan),
    Storage(ColumnSetting, String, SourceSpan),
}

fn column(i: Grammar<'_>) -> Parsed<'_, Column> {
    let nullable = rule! {"NULL"}.map(|t| ColumnSuffix::Nullable(true, t.span));
    let required = spanned(rule! {"NOT" ~ ^"NULL"}).map(|(_, s)| ColumnSuffix::Nullable(false, s));
    let encoding = rule! {"ENCODING"}.map(|_| ColumnSetting::Encoding);
    let compression = rule! {"COMPRESSION"}.map(|_| ColumnSetting::Compression);
    let storage = spanned(rule! {(#encoding | #compression) ~ ^#string})
        .map(|((setting, value), span)| ColumnSuffix::Storage(setting, value, span));
    let suffix = rule! {#required | #nullable | #storage};
    let ty = expression::ty;
    let (rest, (name, data_type, suffixes)) = rule! {#ident ~ ^#ty ~ #suffix*}.parse(i)?;
    let mut nullable = None;
    let mut overrides = Vec::new();
    for suffix in suffixes {
        match suffix {
            ColumnSuffix::Nullable(value, span) => {
                if nullable.replace(value).is_some() {
                    return Err(nom::Err::Failure(SyntaxError::at_span(
                        span,
                        "Column nullability specified more than once",
                    )));
                }
            }
            ColumnSuffix::Storage(setting, value, span) => overrides.push(ColumnOverride {
                column: name.clone(),
                setting,
                value,
                span,
            }),
        }
    }
    Ok((
        rest,
        (
            ColumnDef {
                name,
                data_type,
                nullable: nullable.unwrap_or(true),
            },
            overrides,
        ),
    ))
}
enum StorageClause {
    OrderBy(Vec<OrderByExpr>),
    Options(Vec<SqlOption>),
    Named(SqlOption),
    Partition(Vec<PartitionExpr>, Vec<Column>, SourceSpan),
}

pub(crate) fn partition_transform(i: Grammar<'_>) -> Parsed<'_, PartitionExpr> {
    let args = enclosed_list("(", ")", spanned(expr), false);
    let (rest, ((name, args), span)) = spanned(rule! {#word ~ #args}).parse(i)?;
    let error = |at, message| nom::Err::Failure(SyntaxError::at_span(at, message));
    let (transform, column) = match name.text.to_ascii_lowercase().as_str() {
        kind @ ("bucket" | "truncate") => {
            let [param, column] = args.as_slice() else {
                return Err(error(
                    span,
                    "bucket and truncate require two arguments (positive integer, column)",
                ));
            };
            let width = match &param.0.kind {
                ExprKind::Value(ValueWithSpan {
                    value: Value::Number(n),
                    ..
                }) => n.parse::<i32>().ok(),
                _ => None,
            };
            let Some(width) = width.filter(|n| *n > 0) else {
                return Err(error(
                    param.1,
                    "Partition parameter must be a positive 32-bit integer",
                ));
            };
            let transform = if kind == "bucket" {
                PartitionTransform::Bucket(width as u32)
            } else {
                PartitionTransform::Truncate(width as u32)
            };
            (transform, column)
        }
        kind => {
            let Some(transform) = PartitionTransform::parse(kind) else {
                return Err(error(span, "Unknown Iceberg partition transform"));
            };
            let [column] = args.as_slice() else {
                return Err(error(
                    span,
                    "Partition transform requires exactly one column argument",
                ));
            };
            (transform, column)
        }
    };
    let ExprKind::Identifier(id) = &column.0.kind else {
        return Err(error(
            column.1,
            "Expected a column name in partition transform",
        ));
    };
    Ok((
        rest,
        PartitionExpr {
            column: id.clone(),
            transform,
            span: Some(span),
        },
    ))
}

fn partition_field(i: Grammar<'_>) -> Parsed<'_, (PartitionExpr, Option<Column>)> {
    let transform = partition_transform.map(|field| (field, None));
    let quoted = spanned(string).map(|(name, span)| Ident {
        span: Some(span),
        ..Ident::new(name)
    });
    let single = rule! {(#ident | #quoted) ~ &("," | ")")}.map(|(id, _)| (id.into(), None));
    let typed = column.map(|def| (def.0.name.clone().into(), Some(def)));
    rule! {#transform | #single | #typed}.parse(i)
}
fn clause(i: Grammar<'_>) -> Parsed<'_, StorageClause> {
    let opts = rule! {"WITH" ~ ^#options}.map(|(_, opts)| StorageClause::Options(opts));
    let location = rule! {"LOCATION" ~ ^#string_atom}.map(|(_, s)| ("location", s));
    let using = rule! {"USING" ~ ^#atom}.map(|(_, v)| ("format", v));
    let named = spanned(rule! {#location | #using}).map(|((key, atom), span)| {
        StorageClause::Named(SqlOption {
            key: key.into(),
            member: None,
            value: OptionValue::Scalar(atom),
            span,
        })
    });
    let fields = |i| {
        let (rest, (items, span)) =
            spanned(enclosed_list("(", ")", partition_field, true)).parse(i)?;
        if items.is_empty() {
            return Err(nom::Err::Failure(SyntaxError::at_span(
                span,
                "PARTITION BY requires at least one partition field",
            )));
        }
        let (values, types): (Vec<_>, Vec<_>) = items.into_iter().unzip();
        Ok((
            rest,
            StorageClause::Partition(values, types.into_iter().flatten().collect(), span),
        ))
    };
    let single = spanned(atom).map(|(atom, span)| {
        StorageClause::Named(SqlOption {
            key: "partition_by".into(),
            member: None,
            value: OptionValue::Scalar(atom),
            span,
        })
    });
    let partition = rule! {"PARTITION" ~ ^"BY" ~ ^(#fields | #single)}.map(|(_, _, clause)| clause);
    let order = rule! {"ORDER" ~ ^"BY" ~ ^#comma1(query::order,false)}
        .map(|(_, _, v)| StorageClause::OrderBy(v));
    rule! {#order | #opts | #named | #partition}.parse(i)
}

pub(crate) fn create(i: Grammar<'_>) -> Parsed<'_, Statement> {
    let (i, (_, replace, temp, storage, _, if_absent)) = rule! {
        "CREATE" ~ ("OR" ~ ^"REPLACE")? ~ ("TEMP" | "TEMPORARY")? ~ ("ICEBERG" | "EXTERNAL")?
        ~ "TABLE" ~ ("IF" ~ ^"NOT" ~ ^"EXISTS")?
    }
    .parse(i)?;
    let conflict = match (replace.is_some(), if_absent.as_ref()) {
        (true, Some((token, _, _))) => {
            return Err(nom::Err::Failure(SyntaxError::at_span(
                token.span,
                "CREATE TABLE cannot combine OR REPLACE and IF NOT EXISTS",
            )));
        }
        (true, None) => CreateConflict::Replace,
        (false, Some(_)) => CreateConflict::Ignore,
        (false, None) => CreateConflict::Error,
    };
    if let Some(token) = storage {
        return Err(nom::Err::Failure(SyntaxError::at_span(
            token.span,
            if token.word("ICEBERG") {
                "CREATE ICEBERG TABLE is not supported; use CREATE TABLE ... USING iceberg"
            } else {
                "CREATE EXTERNAL TABLE is not supported; configure a Goosefile.toml [tables] entry, REGISTER TABLE ... USING iceberg LOCATION ..., CREATE VIEW, or read_<format>(...)"
            },
        )));
    }
    let cols = rule! {"(" ~ ^#comma1(column,true) ~ ^")"}.map(|(_, v, _)| v);
    let body = query::query;
    let query = rule! {"AS" ~ ^#body}.map(|(_, q)| Box::new(q));
    let version = relation::table_version;
    let clone_tail = rule! {"CLONE" ~ ^#name ~ #version? ~ #spanned(rule! {#clause*})}
        .map(|(_, src, ver, (more, more_span))| (src, ver, more, more_span));
    let clauses = spanned(rule! {#clause*});
    let (rest, (table_name, declared, (mut clauses, mut span), query, clone)) =
        rule! {^#name ~ #cols? ~ #clauses ~ #query? ~ #clone_tail?}.parse(i)?;
    let clone_source = if let Some((src, ver, more, more_span)) = clone {
        if !more.is_empty() {
            if clauses.is_empty() {
                span = more_span;
            }
            clauses.extend(more);
        }
        Some((src, ver))
    } else {
        None
    };
    let mut column_overrides = Vec::new();
    let mut partitions = Vec::new();
    let mut partition_fields = None;
    let mut partition_span = None;
    let mut options = Vec::new();
    let storage_span = (!clauses.is_empty()).then_some(span);
    let mut take_column = |(col, opts): Column| {
        column_overrides.extend(opts);
        col
    };
    let columns = declared.map(|cols| cols.into_iter().map(&mut take_column).collect());
    let mut order_by = Vec::new();
    for clause in clauses {
        match clause {
            StorageClause::OrderBy(v) => {
                if !order_by.is_empty() {
                    return Err(nom::Err::Failure(SyntaxError::at_span(
                        span,
                        "Duplicate CREATE TABLE ORDER BY",
                    )));
                }
                order_by = v;
            }
            StorageClause::Options(opts) => options.extend(opts),
            StorageClause::Named(opt) => options.push(opt),
            StorageClause::Partition(fields, cols, span) => {
                if partition_fields.replace(fields).is_some() {
                    return Err(nom::Err::Failure(SyntaxError::at_span(
                        span,
                        "Duplicate CREATE TABLE option 'partition_by'",
                    )));
                }
                partition_span = Some(span);
                partitions.extend(cols.into_iter().map(&mut take_column));
            }
        }
    }
    let source = match (query, columns, clone_source) {
        (Some(_), _, Some(_)) => {
            return Err(nom::Err::Failure(
                rest.error("CREATE TABLE cannot combine AS query and CLONE"),
            ));
        }
        (_, Some(_), Some(_)) => {
            return Err(nom::Err::Failure(rest.error(
                "CREATE TABLE ... CLONE does not accept column definitions",
            )));
        }
        (None, None, Some((source, version))) => CreateSource::Clone { source, version },
        (Some(q), cols, None) => CreateSource::Query(q, cols),
        (None, Some(cols), None) => CreateSource::Columns(cols),
        (None, None, None) => {
            return Err(nom::Err::Failure(rest.error(
                "CREATE TABLE expects columns or AS query (or CLONE source)",
            )));
        }
    };
    Ok((
        rest,
        Statement::Create(Box::new(ParsedCreate {
            order_by,
            temporary: temp.is_some(),
            table_name,
            source,
            partition_fields: partition_fields.unwrap_or_default(),
            partition_span,
            partition_columns: partitions,
            storage_span,
            options,
            column_overrides,
            conflict,
        })),
    ))
}
