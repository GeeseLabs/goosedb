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

use super::ident;
use super::input::Grammar;
use super::input::Parsed;
use super::input::match_text;
use super::input::token_if;
use super::name;
use super::storage;
use crate::ast::CatalogCommand;
use crate::ast::ContextTarget;
use crate::ast::OptimizeKind;
use crate::ast::SandboxSetting;
use crate::lexer::Kind;

fn sandbox_setting(i: Grammar<'_>) -> Parsed<'_, SandboxSetting> {
    token_if(
        |t| {
            t.kind == Kind::Word
                && matches!(
                    t.text.to_ascii_lowercase().as_str(),
                    "sandbox_read_only"
                        | "sandbox_deny_local"
                        | "sandbox_max_scan_bytes"
                        | "sandbox_max_memory"
                        | "sandbox_timeout_ms"
                        | "sandbox_max_recursion_depth"
                        | "sandbox_lock"
                )
        },
        "Expected a sandbox setting",
    )
    .map(|t| match t.text.to_ascii_lowercase().as_str() {
        "sandbox_read_only" => SandboxSetting::ReadOnly,
        "sandbox_deny_local" => SandboxSetting::DenyLocal,
        "sandbox_max_scan_bytes" => SandboxSetting::MaxScanBytes,
        "sandbox_max_memory" => SandboxSetting::MaxMemory,
        "sandbox_timeout_ms" => SandboxSetting::TimeoutMs,
        "sandbox_max_recursion_depth" => SandboxSetting::MaxRecursionDepth,
        "sandbox_lock" => SandboxSetting::Lock,
        _ => unreachable!(),
    })
    .parse(i)
}

fn sandbox_value(i: Grammar<'_>) -> Parsed<'_, Option<String>> {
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

pub(super) fn command(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let number = token_if(|t| t.kind == Kind::Number, "Expected a nonnegative integer");
    let set_depth = rule! { "SET" ~ "LOCAL"? ~ "MAX_RECURSION_DEPTH" ~ ^"=" ~ "-"? ~ ^#number }
        .map(|(_, _, _, _, sign, value)| {
            let mut depth = value.value();
            if sign.is_some() {
                depth.insert(0, '-');
            }
            CatalogCommand::SetRecursionDepth(Some(depth))
        });
    let reset_depth =
        rule! { "RESET" ~ "MAX_RECURSION_DEPTH" }.map(|_| CatalogCommand::SetRecursionDepth(None));
    let show_depth =
        rule! { "SHOW" ~ "MAX_RECURSION_DEPTH" }.map(|_| CatalogCommand::ShowRecursionDepth);
    let set_sandbox = rule! {
        "SET" ~ ("LOCAL" | "SESSION")? ~ #sandbox_setting ~ ^("=" | "TO") ~ ^#sandbox_value
    }
    .map(|(_, _, setting, _, value)| CatalogCommand::SetSandbox((setting, value)));
    let reset_sandbox = rule! { "RESET" ~ #sandbox_setting }
        .map(|(_, setting)| CatalogCommand::SetSandbox((setting, None)));
    let show_sandbox = rule! { "SHOW" ~ "SANDBOX" }.map(|_| CatalogCommand::ShowSandbox);
    let use_stmt =
        rule! { "USE" ~ ^#ident ~ ("." ~ ^#ident)? }.map(|(_, database, ns)| CatalogCommand::Use {
            database,
            namespace: ns.map(|(_, n)| n),
        });
    let dbs = rule! { "SHOW" ~ "CATALOGS" }.map(|_| CatalogCommand::ShowDatabases);
    let schemas = rule! { "SHOW" ~ "SCHEMAS" ~ (("FROM" | "IN") ~ ^#ident)? }.map(|(_, _, db)| {
        CatalogCommand::ShowSchemas {
            database: db.map(|(_, name)| name),
        }
    });
    let tables = rule! { "SHOW" ~ "TABLES" ~ ("FROM" | "IN") ~ ^#ident ~ ("." ~ ^#ident)? }.map(
        |(_, _, _, database, ns)| CatalogCommand::ShowTablesFrom {
            database,
            namespace: ns.map(|(_, n)| n),
        },
    );
    let views = rule! { "SHOW" ~ "VIEWS" ~ ("FROM" | "IN") ~ ^#ident ~ ("." ~ ^#ident)? }.map(
        |(_, _, _, database, ns)| CatalogCommand::ShowViewsFrom {
            database,
            namespace: ns.map(|(_, n)| n),
        },
    );
    let table_name = name;
    let path = storage::string;
    let register = rule! { "REGISTER" ~ ^"TABLE" ~ ^#table_name ~ ^"USING" ~ ^"ICEBERG" ~ ^"LOCATION" ~ ^#path }
        .map(|(_, _, name, _, _, _, location)| CatalogCommand::RegisterTable { name: name.0, location });
    rule! { #set_depth | #reset_depth | #show_depth | #set_sandbox | #reset_sandbox | #show_sandbox | #restricted | #use_stmt | #dbs | #schemas | #views | #tables | #register | #optimize }
        .parse(i)
}

fn optimize(i: Grammar<'_>) -> Parsed<'_, CatalogCommand> {
    let (after_kw, _) = match_text("OPTIMIZE")(i)?;
    if after_kw.peek().is_some_and(|t| t.word("DATABASE")) {
        return Err(nom::Err::Failure(after_kw.error(
            "OPTIMIZE DATABASE is not supported; use OPTIMIZE [TABLE] <target>",
        )));
    }
    let location = storage::string.map(ContextTarget::Location);
    let name = rule! { #ident ~ ("." ~ ^#ident)? ~ ("." ~ ^#ident)? }.map(|(a, b, c)| {
        ContextTarget::Name(
            std::iter::once(a)
                .chain(b.map(|(_, v)| v))
                .chain(c.map(|(_, v)| v))
                .collect(),
        )
    });
    let options = storage::options;
    let (rest, (kind, target, options)) =
        rule! { "TABLE"? ~ (#location | #name)? ~ #options? }.parse(after_kw)?;
    Ok((
        rest,
        CatalogCommand::Optimize {
            kind: if kind.is_some() {
                OptimizeKind::Table
            } else {
                OptimizeKind::Auto
            },
            target,
            options: options.unwrap_or_default(),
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
