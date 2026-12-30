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

use crate::ast::CatalogCommand;
use crate::ast::ContextTarget;
use crate::ast::OptimizeKind;
use crate::lexer::Kind;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::match_text;
use crate::parser::input::token_if;
use crate::parser::name;
use crate::parser::storage;

/// The right-hand side of `SET <name> = <value>`. `DEFAULT` yields `None`.
fn setting_value(i: Grammar<'_>) -> Parsed<'_, Option<String>> {
    let default_kw = match_text("DEFAULT").map(|_| None);
    let quoted = storage::string.map(Some);
    let number = token_if(|t| t.kind == Kind::Number, "Expected a number");
    let unit = token_if(|t| t.kind == Kind::Word, "Expected a unit");
    let signed_num = rule! { "-"? ~ #number ~ #unit? }.map(|(sign, num, unit)| {
        let mut s = num.value();
        if sign.is_some() {
            s.insert(0, '-');
        }
        if let Some(u) = unit {
            s.push_str(&u.value());
        }
        Some(s)
    });
    let bare_word = token_if(
        |t| t.kind == Kind::Word,
        "Expected a boolean, integer, size literal, or DEFAULT",
    )
    .map(|t| Some(t.value()));
    rule! { #default_kw | #quoted | #signed_num | #bare_word }.parse(i)
}

pub(crate) fn command(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let set = rule! {
        "SET" ~ ("LOCAL" | "SESSION")? ~ #ident ~ ("=" | "TO") ~ ^#setting_value
    }
    .map(|(_, _, name, _, value)| CatalogCommand::Set { name, value });
    let reset =
        rule! { "RESET" ~ ^#ident }.map(|(_, name)| CatalogCommand::Set { name, value: None });
    let use_stmt =
        rule! { "USE" ~ ^#ident ~ ("." ~ ^#ident)? }.map(|(_, database, ns)| CatalogCommand::Use {
            database,
            namespace: ns.map(|(_, n)| n),
        });
    let table_name = name;
    let path = storage::string;
    let register = rule! {
        "REGISTER" ~ ^"TABLE" ~ ^#table_name ~ ("USING" ~ ^#ident)? ~ ^"LOCATION" ~ ^#path
    }
    .map(
        |(_, _, name, format, _, location)| CatalogCommand::RegisterTable {
            name: name.0,
            format: format.map(|(_, format)| format),
            location,
        },
    );
    rule! { #set | #reset | #restricted | #use_stmt | #register | #optimize }.parse(i)
}

fn optimize(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let (after_kw, _) = match_text("OPTIMIZE")(i)?;
    if after_kw.peek().is_some_and(|t| t.word("DATABASE")) {
        return Err(nom::Err::Failure(after_kw.error(
            "OPTIMIZE DATABASE is not supported; use OPTIMIZE [TABLE] <target>",
        )));
    }
    let location = storage::string.map(ContextTarget::Location);
    let name = rule! { !("WITH" ~ "(") ~ #ident ~ ("." ~ ^#ident)? ~ ("." ~ ^#ident)? }.map(
        |(_, a, b, c)| {
            ContextTarget::Name(
                std::iter::once(a)
                    .chain(b.map(|(_, v)| v))
                    .chain(c.map(|(_, v)| v))
                    .collect(),
            )
        },
    );
    let options = storage::with_options;
    let (rest, (kind, target, options)) =
        rule! { "TABLE"? ~ (#location | #name)? ~ #options }.parse(after_kw)?;
    Ok((
        rest,
        CatalogCommand::Optimize {
            kind: if kind.is_some() {
                OptimizeKind::Table
            } else {
                OptimizeKind::Auto
            },
            target,
            options,
        },
    ))
}

fn restricted(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let secret =
        rule! { ("CREATE" | "DROP") ~ ("OR" ~ "REPLACE"?)? ~ ("TEMP" | "TEMPORARY")? ~ "SECRET" }
            .map(|_| "Declare secrets in a workspace");
    let inspect = rule! { "SHOW" ~ "SECRETS" }.map(|_| "Inspect redacted secrets in the workspace");
    let settings = rule! { "ATTACH" | "DETACH" | "SET" }
        .map(|_| "Configure mounts, settings and defaults in a workspace");
    let (_, message) = rule! { #secret | #inspect | #settings }.parse(i)?;
    Err(nom::Err::Failure(i.error(message)))
}
