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

use crate::ast::Exploratory;
use crate::ast::ExprWithAlias;
use crate::ast::Ident;
use crate::ast::Query;
use crate::ast::SelectItem;
use crate::ast::Statement;
use crate::lexer::Token;
use crate::parser::Result;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::SyntaxError;
use crate::parser::input::comma1;
use crate::parser::input::match_text;
use crate::parser::input::production;
use crate::parser::input::spanned;
use crate::parser::query;
use crate::parser::query::with_clause;
use crate::parser::query_start;

pub(crate) fn statement(i: Grammar<'_>) -> Parsed<'_, Statement> {
    fn head(i: Grammar<'_>) -> Parsed<'_, Token<'_>> {
        rule! {"SUMMARIZE" | "PIVOT" | "UNPIVOT"}.parse(i)
    }
    let start = rule! {#head | "WITH"};
    let body = production(|p| {
        p.nested(|p| {
            let (with, verb) = p.accept(rule! {#with_clause? ~ #head?})?;
            let Some(verb) = verb else {
                let query = p.accept(query::query_body)?;
                return Ok(Statement::Query(Box::new(query::with_scope(with, query))));
            };
            let operation = if verb.word("SUMMARIZE") {
                let input = p.accept(summary_input)?;
                Exploratory::Summary(Box::new(query::with_scope(with, input)))
            } else {
                let query = p.accept(pivot_input)?;
                let input = Box::new(query::with_scope(with, query));
                if verb.word("PIVOT") {
                    p.pivot_operation(input)?
                } else {
                    p.unpivot_operation(input)?
                }
            };
            let (tail, span) = p.accept(spanned(query::modifiers))?;
            Ok(Statement::Exploratory(Box::new((
                operation,
                (span.start != span.end).then_some(tail),
            ))))
        })
    });
    rule! {&#start ~ ^#body}.map(|(_, v)| v).parse(i)
}
fn summary_input(i: Grammar<'_>) -> Parsed<'_, Query> {
    let query = query::query;
    let q = rule! {&#query_start ~ ^#query}.map(|(_, q)| q);
    let rel = query::relation_query;
    rule! {#q | #rel}.parse(i)
}
fn pivot_input(i: Grammar<'_>) -> Parsed<'_, Query> {
    let q = query::relation_query;
    let mods = query::modifiers;
    rule! {#q ~ #mods ~ ^"ON"}
        .map(|(mut q, m, _)| {
            q.modifiers = m;
            q
        })
        .parse(i)
}

fn expressions_with_alias(i: Grammar<'_>) -> Parsed<'_, Vec<ExprWithAlias>> {
    fn element(i: Grammar<'_>) -> Parsed<'_, ExprWithAlias> {
        let (rest, item) = query::item(i)?;
        let (expr, alias) = match item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias)),
            _ => return Err(nom::Err::Failure(i.error("Expected an expression"))),
        };
        Ok((rest, ExprWithAlias { expr, alias }))
    }
    comma1(element, true)(i)
}

impl Grammar<'_> {
    fn pivot_operation(&mut self, input: Box<Query>) -> Result<Exploratory> {
        let on = self.pivot_key()?;
        let any = rule! { "ANY" ~ &")" }.map(|_| None);
        let list = expressions_with_alias.map(Some);
        let values = rule! { "IN" ~ ^"(" ~ ^(#any | #list) ~ ^")" }.map(|(_, _, v, _)| v);
        let groups = rule! { "GROUP" ~ ^"BY" ~ ^#expressions_with_alias }
            .map(|(_, _, items)| items.into_iter().map(|item| item.expr).collect());
        let aggregate = production(Grammar::expr);
        let (values, _, aggregate, groups) =
            self.accept(rule! { #values? ~ ^"USING" ~ ^#aggregate ~ #groups? })?;
        Ok(Exploratory::Pivot {
            input,
            on: Box::new(on),
            values: values.flatten(),
            aggregate: Box::new(aggregate),
            groups,
        })
    }

    fn unpivot_operation(&mut self, input: Box<Query>) -> Result<Exploratory> {
        let columns = self.accept(expressions_with_alias)?;
        let nulls =
            || rule! { ("INCLUDE" | "EXCLUDE") ~ ^"NULLS" }.map(|(mode, _)| mode.word("INCLUDE"));
        let names = rule! { "INTO" ~ ^"NAME" ~ ^#ident ~ ^"VALUE" ~ ^#ident }
            .map(|(_, _, name, _, value)| (name, value));
        let trailing =
            rule! {("INCLUDE" | "EXCLUDE") ~ ^"NULLS"}.map(|(t, _)| (t.word("INCLUDE"), t.span));
        let (before, names, after) = self.accept(rule! {#nulls()? ~ #names? ~ #trailing?})?;
        if let (Some(_), Some((_, span))) = (before, after) {
            return Err(SyntaxError::at_span(
                span,
                "Specify UNPIVOT null handling only once",
            ));
        }
        let (name, value) = names.unwrap_or_else(|| (Ident::new("name"), Ident::new("value")));
        Ok(Exploratory::Unpivot {
            input,
            columns,
            name,
            value,
            include_nulls: before.or(after.map(|(v, _)| v)).unwrap_or(false),
        })
    }
}
