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

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;

use stacksafe::stacksafe;

use crate::expr::AggFunc;
use crate::expr::BinaryOp;
use crate::expr::Expr;
use crate::expr::ScalarFunc;
use crate::expr::UnaryOp;
use crate::plan::AsofMatchOp;
use crate::plan::JoinKind;
use crate::plan::JoinType;
use crate::plan::LogicalPlan;
use crate::plan::ParquetEncoderProfile;
use crate::plan::Partitioning;
use crate::plan::SinkFormat;
use crate::plan::SinkSpec;
use crate::plan::SinkWriteMode;
use crate::plan::SortExpr;

mod explain;
mod profile;
pub use explain::ExplainFormat;
pub use explain::ExplainNode;

/// Shared by a plan and any subqueries nested in its expressions.
pub struct CteLabels(Option<RefCell<HashMap<u64, u64>>>);

impl Default for CteLabels {
    fn default() -> Self {
        Self(Some(RefCell::default()))
    }
}

impl CteLabels {
    pub fn label(&self, id: u64) -> u64 {
        let Some(labels) = &self.0 else { return id };
        let mut labels = labels.borrow_mut();
        let next = labels.len() as u64 + 1;
        *labels.entry(id).or_insert(next)
    }

    pub(crate) fn expr<'a>(&'a self, expr: &'a Expr) -> impl fmt::Display + 'a {
        fmt::from_fn(move |f| expr.fmt_with_labels(f, self))
    }

    pub(crate) fn list(&self, exprs: &[Expr]) -> String {
        exprs
            .iter()
            .map(|e| self.expr(e).to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub(crate) fn sort(&self, exprs: &[SortExpr]) -> String {
        exprs
            .iter()
            .map(|e| e.display_with_labels(self).to_string())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            BinaryOp::Add => "+",
            BinaryOp::Sub => "-",
            BinaryOp::Mul => "*",
            BinaryOp::Div => "/",
            BinaryOp::IntDiv => "DIV",
            BinaryOp::Mod => "%",
            BinaryOp::Eq => "=",
            BinaryOp::NotEq => "!=",
            BinaryOp::Lt => "<",
            BinaryOp::LtEq => "<=",
            BinaryOp::Gt => ">",
            BinaryOp::GtEq => ">=",
            BinaryOp::And => "AND",
            BinaryOp::Or => "OR",
            BinaryOp::BitAnd => "&",
            BinaryOp::BitOr => "|",
            BinaryOp::BitXor => "^",
            BinaryOp::ShiftLeft => "<<",
            BinaryOp::ShiftRight => ">>",
            BinaryOp::IsDistinctFrom => "IS DISTINCT FROM",
            BinaryOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for UnaryOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UnaryOp::Not => write!(f, "NOT "),
            UnaryOp::Neg => write!(f, "-"),
            UnaryOp::BitNot => f.write_str("~"),
        }
    }
}

impl fmt::Display for AggFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            AggFunc::Count => "COUNT",
            AggFunc::Sum => "SUM",
            AggFunc::Min => "MIN",
            AggFunc::Max => "MAX",
            AggFunc::Avg => "AVG",
            AggFunc::StddevPop => "STDDEV_POP",
            AggFunc::SkewnessSamp => "SKEWNESS_SAMP",
            AggFunc::SkewnessPop => "SKEWNESS_POP",
            AggFunc::KurtosisSamp => "KURTOSIS_SAMP",
            AggFunc::KurtosisPop => "KURTOSIS_POP",
            AggFunc::VarSamp => "VAR_SAMP",
            AggFunc::VarPop => "VAR_POP",
            AggFunc::Corr => "CORR",
            AggFunc::CovarPop => "COVAR_POP",
            AggFunc::CovarSamp => "COVAR_SAMP",
            AggFunc::StddevSamp | AggFunc::StddevSampCentered => "STDDEV_SAMP",
            AggFunc::AnyValue => "ANY_VALUE",
            AggFunc::BoolAnd => "BOOL_AND",
            AggFunc::BoolOr => "BOOL_OR",
            AggFunc::ArgMax => "ARG_MAX",
            AggFunc::ArgMin => "ARG_MIN",
            AggFunc::StringAgg => "STRING_AGG",
            AggFunc::ArrayAgg => "ARRAY_AGG",
            AggFunc::JsonObjectAgg => "JSON_OBJECT_AGG",
            AggFunc::ApproxCountDistinct => "APPROX_COUNT_DISTINCT",
            AggFunc::ApproxPercentile => "APPROX_PERCENTILE",
            AggFunc::ApproxQuantile => "APPROX_QUANTILE",
            AggFunc::ApproxQuantiles => "APPROX_QUANTILES",
            AggFunc::BitAndAgg => "BIT_AND_AGG",
            AggFunc::BitOrAgg => "BIT_OR_AGG",
            AggFunc::BitXorAgg => "BIT_XOR_AGG",
            AggFunc::Median => "MEDIAN",
            AggFunc::Mode => "MODE",
            AggFunc::PercentileDisc => "PERCENTILE_DISC",
            AggFunc::PercentileCont => "PERCENTILE_CONT",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for ScalarFunc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_labels(f, &CteLabels::default())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprFormatMode {
    Plan,
    OutputName,
}

impl Expr {
    pub(crate) fn fmt_output_name(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_mode(f, &CteLabels::default(), ExprFormatMode::OutputName)
    }

    #[stacksafe]
    fn fmt_with_labels(&self, f: &mut fmt::Formatter<'_>, labels: &CteLabels) -> fmt::Result {
        self.fmt_with_mode(f, labels, ExprFormatMode::Plan)
    }

    #[stacksafe]
    fn fmt_with_mode(
        &self,
        f: &mut fmt::Formatter<'_>,
        labels: &CteLabels,
        mode: ExprFormatMode,
    ) -> fmt::Result {
        let fmt_arg_list = |f: &mut fmt::Formatter<'_>, args: &[Expr], arg_mode: ExprFormatMode| {
            for (i, arg) in args.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                arg.fmt_with_mode(f, labels, arg_mode)?;
            }
            Ok(())
        };
        match self {
            Expr::OuterColumn {
                qualifier,
                name,
                depth,
                ..
            } => write!(
                f,
                "outer[{depth}].{}{name}",
                qualifier
                    .as_ref()
                    .map(|q| format!("{q}."))
                    .unwrap_or_default()
            ),
            Expr::ScalarSubquery(p) => match mode {
                ExprFormatMode::OutputName => {
                    let schema = p.schema();
                    let name = schema
                        .fields
                        .first()
                        .filter(|field| !field.name.is_empty())
                        .map_or("scalar_subquery", |field| field.name.as_str());
                    f.write_str(name)
                }
                ExprFormatMode::Plan => write!(
                    f,
                    "scalar({})",
                    p.format_node(labels).render(ExplainFormat::Text).trim()
                ),
            },
            Expr::Exists { subquery, negated } => write!(
                f,
                "{}EXISTS({})",
                if *negated { "NOT " } else { "" },
                subquery
                    .format_node(labels)
                    .render(ExplainFormat::Text)
                    .trim()
            ),
            Expr::InSubquery {
                expr,
                subquery,
                comparison,
                negated,
            } if *comparison != BinaryOp::Eq => {
                if *negated {
                    write!(f, "NOT (")?;
                }
                write!(
                    f,
                    "{} {comparison} ANY ({})",
                    labels.expr(expr),
                    subquery
                        .format_node(labels)
                        .render(ExplainFormat::Text)
                        .trim()
                )?;
                if *negated {
                    write!(f, ")")?;
                }
                Ok(())
            }
            Expr::InSubquery {
                comparison: _,
                expr,
                subquery,
                negated,
            } => write!(
                f,
                "{} {}IN ({})",
                labels.expr(expr),
                if *negated { "NOT " } else { "" },
                subquery
                    .format_node(labels)
                    .render(ExplainFormat::Text)
                    .trim()
            ),
            Expr::Column {
                qualifier, name, ..
            } => match (mode, qualifier) {
                (ExprFormatMode::Plan, Some(q)) => write!(f, "{q}.{name}"),
                _ => f.write_str(name),
            },
            Expr::Literal(v) => match (mode, v) {
                (ExprFormatMode::OutputName, other) => write!(f, "{other}"),
                (ExprFormatMode::Plan, crate::types::ScalarValue::Utf8(s)) => write!(f, "'{s}'"),
                (ExprFormatMode::Plan, crate::types::ScalarValue::Date32(_)) => {
                    write!(f, "DATE '{v}'")
                }
                (ExprFormatMode::Plan, other) => write!(f, "{other}"),
            },
            Expr::BinaryExpr {
                left, op, right, ..
            } => write!(f, "({} {op} {})", labels.expr(left), labels.expr(right)),
            Expr::UnaryExpr { op, expr, .. } => write!(f, "{op}{}", labels.expr(expr)),
            Expr::Cast { expr, data_type } => {
                write!(f, "CAST({} AS {data_type})", labels.expr(expr))
            }
            Expr::TryCast { expr, data_type } => {
                write!(f, "TRY_CAST({} AS {data_type})", labels.expr(expr))
            }
            Expr::Try(expr) => write!(f, "TRY({})", labels.expr(expr)),
            Expr::Aggregate {
                func,
                args,
                distinct,
                ignore_nulls,
                limit,
                order_by,
                filter,
                ..
            } => {
                let arg_mode = if mode == ExprFormatMode::OutputName
                    && (!order_by.is_empty() || *ignore_nulls || limit.is_some())
                {
                    ExprFormatMode::Plan
                } else {
                    mode
                };
                if args.is_empty() {
                    write!(f, "{func}(*)")?;
                } else {
                    let d = if *distinct { "DISTINCT " } else { "" };
                    write!(f, "{func}({d}")?;
                    fmt_arg_list(f, args, arg_mode)?;
                    if *ignore_nulls {
                        write!(f, " IGNORE NULLS")?;
                    }
                    if !order_by.is_empty() {
                        write!(f, " ORDER BY ")?;
                        for (i, key) in order_by.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(
                                f,
                                "{} {} NULLS {}",
                                labels.expr(&key.expr),
                                if key.asc { "ASC" } else { "DESC" },
                                if key.nulls_first { "FIRST" } else { "LAST" }
                            )?;
                        }
                    }
                    if let Some(limit) = limit {
                        write!(f, " LIMIT {limit}")?;
                    }
                    write!(f, ")")?;
                }
                if let Some(predicate) = filter {
                    write!(f, " FILTER (WHERE {})", labels.expr(predicate))?;
                }
                Ok(())
            }
            Expr::ScalarFunction { func, args, .. } => {
                write!(f, "{func}(")?;
                fmt_arg_list(f, args, mode)?;
                f.write_str(")")
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                write!(f, "CASE")?;
                if let Some(op) = operand {
                    write!(f, " {}", labels.expr(op))?;
                }
                for (w, t) in when_then {
                    write!(f, " WHEN {} THEN {}", labels.expr(w), labels.expr(t))?;
                }
                if let Some(el) = else_expr {
                    write!(f, " ELSE {}", labels.expr(el))?;
                }
                write!(f, " END")
            }
            Expr::IsNull(e) => write!(f, "({} IS NULL)", labels.expr(e)),
            Expr::IsNotNull(e) => write!(f, "({} IS NOT NULL)", labels.expr(e)),
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let not_s = if *negated { " NOT" } else { "" };
                write!(
                    f,
                    "({}{not_s} BETWEEN {} AND {})",
                    labels.expr(expr),
                    labels.expr(low),
                    labels.expr(high)
                )
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let not_s = if *negated { " NOT" } else { "" };
                let items = labels.list(list);
                write!(f, "({}{not_s} IN ({items}))", labels.expr(expr))
            }
        }
    }
}

impl fmt::Display for AsofMatchOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            AsofMatchOp::GtEq => ">=",
            AsofMatchOp::Gt => ">",
            AsofMatchOp::LtEq => "<=",
            AsofMatchOp::Lt => "<",
        })
    }
}

impl fmt::Display for JoinType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            JoinType::Inner => "Inner",
            JoinType::Left => "Left",
            JoinType::Full => "Full",
            JoinType::LeftMark => "LeftMark",
            JoinType::LeftMarkIn => "LeftMarkIn",
            JoinType::Single => "Single",
            JoinType::Right => "Right",
            JoinType::Cross => "Cross",
            JoinType::LeftSemi => "LeftSemi",
            JoinType::LeftAnti => "LeftAnti",
            JoinType::RightSemi => "RightSemi",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for SortExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.display_with_labels(&CteLabels::default()).fmt(f)
    }
}

impl SortExpr {
    fn display_with_labels<'a>(&'a self, labels: &'a CteLabels) -> impl fmt::Display + 'a {
        let dir = if self.asc { "ASC" } else { "DESC" };
        let nulls = if self.nulls_first {
            "NULLS FIRST"
        } else {
            "NULLS LAST"
        };
        fmt::from_fn(move |f| write!(f, "{} {dir} {nulls}", labels.expr(&self.expr)))
    }
}

impl fmt::Display for Partitioning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Partitioning::Single => write!(f, "Single"),
            Partitioning::RoundRobin(n) => write!(f, "RoundRobin({n})"),
            Partitioning::Hash(exprs, n) => {
                let ks: Vec<String> = exprs.iter().map(|e| e.to_string()).collect();
                write!(f, "Hash([{}], {n})", ks.join(", "))
            }
            Partitioning::Broadcast => write!(f, "Broadcast"),
        }
    }
}

impl fmt::Display for SinkFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            SinkFormat::Parquet => "Parquet",
            SinkFormat::Iceberg => "Iceberg",
            SinkFormat::Jsonl => "Jsonl",
            SinkFormat::Csv => "Csv",
            SinkFormat::Goose => "Goose",
            SinkFormat::Memory => "Memory",
            SinkFormat::Custom(driver) => driver,
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for SinkWriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            SinkWriteMode::Overwrite => "Overwrite",
            SinkWriteMode::Append => "Append",
            SinkWriteMode::ErrorIfExists => "ErrorIfExists",
        };
        write!(f, "{s}")
    }
}

impl fmt::Display for ParquetEncoderProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            ParquetEncoderProfile::FastQuery => "FastQuery",
            ParquetEncoderProfile::Balanced => "Balanced",
            ParquetEncoderProfile::CompactArchive => "CompactArchive",
        };
        write!(f, "{s}")
    }
}

/// The root has an empty prefix. A branch continues below a node only
/// when another sibling follows it.
#[derive(Default)]
pub struct TreePrefix {
    ancestors: String,
    branch: &'static str,
    continuation: &'static str,
}

impl TreePrefix {
    pub fn child(&self, is_last: bool) -> Self {
        let (branch, continuation) = if is_last {
            ("└─ ", "   ")
        } else {
            ("├─ ", "│  ")
        };
        Self {
            ancestors: self.continuation(),
            branch,
            continuation,
        }
    }

    pub fn continuation(&self) -> String {
        format!("{}{}", self.ancestors, self.continuation)
    }
}

impl fmt::Display for TreePrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.ancestors)?;
        f.write_str(self.branch)
    }
}

impl ExplainNode {
    pub fn scan(operator: &str, spec: &crate::TableScanSpec, labels: &CteLabels) -> Self {
        let projection = if !spec.scan_fields.is_empty() {
            spec.scan_fields
                .iter()
                .filter_map(|sf| {
                    let name = spec.schema.fields.get(sf.col)?.name.as_str();
                    Some(match sf.projection {
                        crate::ColumnProjection::Full => name.to_owned(),
                        sub => format!("{name}:{}", sub.display_suffix()),
                    })
                })
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            match &spec.projection {
                Some(idxs) => idxs
                    .iter()
                    .filter_map(|&i| spec.schema.fields.get(i).map(|f| f.name.as_str()))
                    .collect::<Vec<_>>()
                    .join(", "),
                None => "*".to_owned(),
            }
        };
        Self::new(operator)
            .attr("table", &spec.table_name)
            .attr("projection", format!("[{projection}]"))
            .optional(
                "filters",
                (!spec.filters.is_empty()).then(|| format!("[{}]", labels.list(&spec.filters))),
            )
    }

    pub fn sink_options(self, spec: &crate::SinkSpec) -> Self {
        let partition_by = if !spec.partition_by.is_empty() {
            Some(format!("[{}]", spec.partition_by.join(", ")))
        } else if !spec.options.iceberg_partitions.is_empty() {
            let entries = spec
                .options
                .iceberg_partitions
                .iter()
                .map(|p| {
                    if p.transform == crate::PartitionTransform::Identity {
                        p.source_col.clone()
                    } else {
                        format!("{}({})", p.transform, p.source_col)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            Some(format!("[{entries}]"))
        } else {
            None
        };
        self.optional("partition_by", partition_by)
            .optional("compression", spec.options.compression.as_ref())
    }
}

impl LogicalPlan {
    pub fn display_tree(&self) -> String {
        self.explain_tree().render(ExplainFormat::Text)
    }

    pub fn explain_tree(&self) -> ExplainNode {
        self.format_node(&CteLabels::default())
    }

    #[stacksafe]
    fn format_node(&self, labels: &CteLabels) -> ExplainNode {
        let keys = |on: &[(Expr, Expr)]| {
            let keys = on
                .iter()
                .map(|(l, r)| format!("{} = {}", labels.expr(l), labels.expr(r)))
                .collect::<Vec<_>>();
            format!("[{}]", keys.join(", "))
        };
        let mut node = match self {
            Self::TableScan(spec) => {
                ExplainNode::scan("TableScan", spec, labels).optional("limit", spec.limit)
            }
            Self::Filter { predicate, .. } => {
                ExplainNode::new("Filter").attr("predicate", labels.expr(predicate))
            }
            Self::Project { exprs, schema, .. } => {
                let items = exprs
                    .iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let rendered = labels.expr(e).to_string();
                        match schema.fields.get(i) {
                            Some(field)
                                if matches!(e, Expr::ScalarSubquery(_))
                                    || field.name != e.output_name() =>
                            {
                                format!("{rendered} AS {}", field.name)
                            }
                            _ => rendered,
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                ExplainNode::new("Project").attr("exprs", format!("[{items}]"))
            }
            Self::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
                ..
            } => {
                let sets = (!grouping_sets.is_empty()).then(|| {
                    let rendered = grouping_sets
                        .iter()
                        .map(|s| {
                            let keys = s
                                .keys
                                .iter()
                                .map(usize::to_string)
                                .collect::<Vec<_>>()
                                .join(", ");
                            format!("({}: [{keys}])", s.id)
                        })
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("[{rendered}]")
                });
                let fmt_named = |exprs: &[Expr], offset: usize| {
                    exprs
                        .iter()
                        .enumerate()
                        .map(|(i, e)| {
                            let rendered = labels.expr(e).to_string();
                            match schema.fields.get(offset + i) {
                                Some(field)
                                    if matches!(e, Expr::ScalarSubquery(_))
                                        || field.name != e.output_name() =>
                                {
                                    format!("{rendered} AS {}", field.name)
                                }
                                _ => rendered,
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                let agg_offset = group_exprs.len() + usize::from(!grouping_sets.is_empty());
                ExplainNode::new("Aggregate")
                    .attr("groupBy", format!("[[{}]]", fmt_named(group_exprs, 0)))
                    .optional("groupingSets", sets)
                    .attr("aggr", format!("[[{}]]", fmt_named(aggr_exprs, agg_offset)))
            }
            Self::Join {
                left,
                right,
                kind,
                condition,
                ..
            } => {
                let (mut on, filter) = crate::plan::split_join_condition(
                    condition.as_ref(),
                    &left.schema_ref(),
                    &right.schema_ref(),
                );
                match kind {
                    JoinKind::Regular(join_type) => ExplainNode::new("Join")
                        .attr("join_type", join_type)
                        .attr("on", keys(&on))
                        .optional("filter", filter.as_ref().map(|e| labels.expr(e))),
                    JoinKind::MarkIn(spec) => {
                        on.push((spec.left_expr.clone(), spec.right_expr.clone()));
                        ExplainNode::new("Join")
                            .attr("join_type", JoinType::LeftMarkIn)
                            .attr("on", keys(&on))
                            .optional("filter", filter.as_ref().map(|e| labels.expr(e)))
                    }
                    JoinKind::Asof(asof) => ExplainNode::new("AsofJoin")
                        .attr("join_type", format!("{:?}", asof.join_type))
                        .attr("on", keys(&on))
                        .attr(
                            "match",
                            format!(
                                "{} {} {}",
                                labels.expr(&asof.left_time),
                                asof.match_op,
                                labels.expr(&asof.right_time)
                            ),
                        ),
                }
            }
            Self::Sort { exprs, .. } => {
                ExplainNode::new("Sort").attr("exprs", format!("[{}]", labels.sort(exprs)))
            }
            Self::Limit { skip, fetch, .. } => ExplainNode::new("Limit")
                .attr("skip", skip)
                .attr("fetch", format!("{fetch:?}")),
            Self::Union { .. } => ExplainNode::new("UnionAll"),
            Self::Unnest {
                outer_on,
                exprs,
                fields,
                ..
            } => {
                let arrays = exprs
                    .iter()
                    .zip(fields)
                    .map(|(e, f)| format!("{} AS {}", labels.expr(e), f.name))
                    .collect::<Vec<_>>();
                ExplainNode::new("Unnest")
                    .attr("exprs", arrays.join(", "))
                    .optional("ordinality", fields.get(exprs.len()).map(|f| &f.name))
                    .optional("outer_on", outer_on.as_ref().map(|e| labels.expr(e)))
            }
            Self::Window {
                window_exprs,
                partition_limit,
                schema,
                ..
            } => {
                let out_offset = schema.len().saturating_sub(window_exprs.len());
                let exprs = window_exprs
                    .iter()
                    .enumerate()
                    .map(|(i, w)| {
                        let name = schema
                            .fields
                            .get(out_offset + i)
                            .map_or("", |f| f.name.as_str());
                        format!(
                            "{} AS {name}",
                            fmt::from_fn(|f| w.fmt_with_labels(f, labels))
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                ExplainNode::new("Window")
                    .attr("exprs", format!("[{exprs}]"))
                    .attr("partition_limit", format!("{partition_limit:?}"))
            }
            Self::WithCtes { ctes, body } => {
                let mut node = ExplainNode::new("WithCtes");
                for cte in ctes {
                    node.children.push(
                        ExplainNode::new("CTE")
                            .attr("id", labels.label(cte.id))
                            .child(cte.plan.format_node(labels)),
                    );
                }
                return node.child(ExplainNode::new("Body").child(body.format_node(labels)));
            }
            Self::CteRef { id, .. } => ExplainNode::new("CteRef").attr("id", labels.label(*id)),
            Self::Values { rows, schema } => ExplainNode::new("Values")
                .attr("rows", rows.len())
                .attr("schema", schema),
        };
        node.children = self
            .children()
            .into_iter()
            .map(|child| child.format_node(labels))
            .collect();
        node
    }
}

impl SinkSpec {
    /// Wrap a child explain tree under a top-level `Sink` header.
    pub fn explain_node(&self, child: ExplainNode) -> ExplainNode {
        let options = &self.options;
        let mut node = ExplainNode::new("Sink")
            .attr("target", &self.target_path)
            .attr("format", &self.format)
            .attr("mode", self.write_mode)
            .attr("profile", options.profile)
            .optional(
                "format_version",
                (self.format == SinkFormat::Iceberg)
                    .then(|| options.effective_iceberg_format_version()),
            )
            .optional("table", self.table_name.as_ref())
            .sink_options(self)
            .optional(
                "col_options",
                (!options.column_options.is_empty()).then(|| {
                    let entries = options
                        .column_options
                        .iter()
                        .map(|(name, opts)| {
                            format!(
                                "{name}: {}/{}",
                                opts.encoding.as_deref().unwrap_or("auto"),
                                opts.compression.as_deref().unwrap_or("default")
                            )
                        })
                        .collect::<Vec<_>>();
                    format!("{{{}}}", entries.join(", "))
                }),
            )
            .optional(
                "format_options",
                (!options.format_options.is_empty())
                    .then(|| format!("{:?}", options.format_options.keys().collect::<Vec<_>>())),
            );
        node.children = vec![child];
        node
    }

    /// Format a top-level sink statement together with its input plan as a text tree.
    pub fn display_tree(&self, input: &LogicalPlan) -> String {
        self.explain_node(input.explain_tree())
            .render(ExplainFormat::Text)
    }
}

impl fmt::Display for LogicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.display_tree())
    }
}
