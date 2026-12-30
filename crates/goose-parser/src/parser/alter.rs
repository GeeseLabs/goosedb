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

//! Schema (namespace) DDL and `ALTER TABLE`.

use nom::Parser;
use nom_rule::rule;

use crate::ast::AlterAction;
use crate::ast::ColumnAction;
use crate::ast::ColumnDef;
use crate::ast::ParsedAlterTable;
use crate::ast::PartitionExpr;
use crate::ast::Statement;
use crate::parser::expression;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::enclosed_list;
use crate::parser::input::match_text;
use crate::parser::input::spanned;
use crate::parser::name;
use crate::parser::storage;

pub(crate) fn create_schema(i: Grammar<'_>) -> Parsed<'_, Statement> {
    rule! {"CREATE" ~ "SCHEMA" ~ ("IF" ~ ^"NOT" ~ ^"EXISTS")? ~ ^#name}
        .map(|(_, _, absent, name)| Statement::CreateSchema {
            name,
            if_not_exists: absent.is_some(),
        })
        .parse(i)
}

pub(crate) fn drop_schema(i: Grammar<'_>) -> Parsed<'_, Statement> {
    rule! {"DROP" ~ "SCHEMA" ~ ("IF" ~ ^"EXISTS")? ~ ^#name ~ ("RESTRICT" | "CASCADE")?}
        .map(|(_, _, exists, name, behavior)| Statement::DropSchema {
            name,
            if_exists: exists.is_some(),
            cascade: behavior.is_some_and(|t| t.word("CASCADE")),
        })
        .parse(i)
}

pub(crate) fn alter_table(i: Grammar<'_>) -> Parsed<'_, Statement> {
    rule! {"ALTER" ~ ^"TABLE" ~ ^#name ~ ^#action : "ALTER TABLE"}
        .map(|(_, _, table, action)| {
            Statement::AlterTable(Box::new(ParsedAlterTable { table, action }))
        })
        .parse(i)
}

fn action(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    rule! {#add_partition | #drop_partition | #add_column | #drop_column | #rename | #alter_column | #set_properties | #unset_properties}
        .parse(i)
}

fn add_partition(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let transform = storage::partition_transform;
    let column = ident.map(PartitionExpr::from);
    rule! {"ADD" ~ "PARTITION" ~ "FIELD" ~ ^(#transform | #column) ~ ("AS" ~ ^#ident)?}
        .map(|(_, _, _, field, name)| AlterAction::AddPartitionField {
            field,
            name: name.map(|(_, name)| name),
        })
        .parse(i)
}

fn drop_partition(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    rule! {"DROP" ~ "PARTITION" ~ "FIELD" ~ ^#ident}
        .map(|(_, _, _, name)| AlterAction::DropPartitionField(name))
        .parse(i)
}

fn add_column(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let ty = expression::ty;
    let string = storage::string;
    rule! {
        "ADD" ~ "COLUMN"? ~ ("IF" ~ "NOT" ~ ^"EXISTS")? ~ ^#ident ~ ^#ty
        ~ ("NOT"? ~ "NULL")? ~ ("COMMENT" ~ ^#string)?
    }
    .map(
        |(_, _, absent, name, data_type, null, comment)| AlterAction::AddColumn {
            column: ColumnDef {
                name,
                data_type,
                nullable: !matches!(null, Some((Some(_), _))),
            },
            comment: comment.map(|(_, text)| text),
            if_not_exists: absent.is_some(),
        },
    )
    .parse(i)
}

fn drop_column(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    rule! {"DROP" ~ ^"COLUMN" ~ ("IF" ~ "EXISTS")? ~ ^#ident}
        .map(|(_, _, exists, name)| AlterAction::DropColumn {
            name,
            if_exists: exists.is_some(),
        })
        .parse(i)
}

fn rename(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let table = rule! {"TO" ~ ^#name}.map(|(_, name)| AlterAction::RenameTable(name));
    let column = rule! {"COLUMN" ~ ^#ident ~ ^"TO" ~ ^#ident}
        .map(|(_, name, _, new_name)| AlterAction::RenameColumn { name, new_name });
    rule! {"RENAME" ~ ^(#table | #column)}
        .map(|(_, action)| action)
        .parse(i)
}

fn alter_column(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let ty = expression::ty;
    let string = storage::string;
    let set_type =
        rule! {("SET" ~ "DATA")? ~ "TYPE" ~ ^#ty}.map(|(_, _, ty)| ColumnAction::Type(ty));
    let comment =
        rule! {"SET"? ~ "COMMENT" ~ ^#string}.map(|(_, _, text)| ColumnAction::Comment(text));
    let set_required =
        spanned(rule! {"SET" ~ "NOT" ~ ^"NULL"}).map(|(_, span)| ColumnAction::SetNotNull(span));
    let drop_required = rule! {"DROP" ~ ^"NOT" ~ ^"NULL"}.map(|_| ColumnAction::DropNotNull);
    rule! {"ALTER" ~ ^"COLUMN" ~ ^#ident ~ ^(#set_type | #comment | #set_required | #drop_required)}
        .map(|(_, _, name, change)| AlterAction::AlterColumn { name, change })
        .parse(i)
}

/// Rejects the retired `TBLPROPERTIES` keyword after `SET` / `UNSET`.
fn properties_keyword(i: Grammar<'_>) -> Parsed<'_, ()> {
    if i.at("TBLPROPERTIES") {
        return Err(nom::Err::Failure(
            i.error("Use SET PROPERTIES (...) or UNSET PROPERTIES (...)"),
        ));
    }
    match_text("PROPERTIES").map(drop).parse(i)
}

fn set_properties(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let options = storage::options;
    rule! {"SET" ~ #properties_keyword ~ ^#options}
        .map(|(_, _, options)| AlterAction::SetProperties(options))
        .parse(i)
}

fn unset_properties(i: Grammar<'_>) -> Parsed<'_, AlterAction> {
    let keys = enclosed_list("(", ")", spanned(storage::string), true);
    rule! {"UNSET" ~ ^#properties_keyword ~ ("IF" ~ ^"EXISTS")? ~ ^#keys}
        .map(|(_, _, exists, keys)| AlterAction::UnsetProperties {
            keys,
            if_exists: exists.is_some(),
        })
        .parse(i)
}
