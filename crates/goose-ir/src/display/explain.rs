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

use std::fmt::Write;

use stacksafe::stacksafe;

use crate::display::TreePrefix;
use crate::display::profile;
use crate::variant::json::write_json_str;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExplainFormat {
    #[default]
    Text,
    Json,
}

/// One operator or section in an explanation. Field order is significant in both formats.
#[derive(Debug)]
pub struct ExplainNode {
    pub operator: String,
    pub attributes: Vec<(String, String)>,
    pub metrics: Option<Vec<(String, String)>>,
    pub children: Vec<Self>,
}

// Plans built from long chains of operators can exceed the native stack.
impl Drop for ExplainNode {
    fn drop(&mut self) {
        let mut stack = std::mem::take(&mut self.children);
        while let Some(mut node) = stack.pop() {
            stack.append(&mut node.children);
        }
    }
}

impl ExplainNode {
    pub fn new(operator: impl Into<String>) -> Self {
        Self {
            operator: operator.into(),
            attributes: Vec::new(),
            metrics: None,
            children: Vec::new(),
        }
    }

    pub fn plans(initial: Option<Self>, optimized: Self, physical: Self) -> Self {
        let mut root = Self::new("Explain");
        if let Some(plan) = initial {
            root = root.child(Self::new("Initial Logical Plan").child(plan));
        }
        root.child(Self::new("Optimized Logical Plan").child(optimized))
            .child(Self::new("Physical Plan").child(physical))
    }

    /// TEXT redaction runs after layout, including line wrapping. JSON must
    /// redact each value before escaping it.
    pub fn render_redacted(mut self, format: ExplainFormat, redact: fn(&str) -> String) -> String {
        match format {
            ExplainFormat::Text => redact(&self.render(format)),
            ExplainFormat::Json => {
                self.redact(redact);
                self.render(format)
            }
        }
    }

    #[stacksafe]
    pub fn redact(&mut self, redact: fn(&str) -> String) {
        if self.operator.contains("://") {
            self.operator = redact(&self.operator);
        }
        for (_, value) in self
            .attributes
            .iter_mut()
            .chain(self.metrics.iter_mut().flatten())
        {
            if value.contains("://") {
                *value = redact(value);
            }
        }
        for child in &mut self.children {
            child.redact(redact);
        }
    }

    pub fn attr(mut self, key: &str, value: impl ToString) -> Self {
        self.attributes.push((key.into(), value.to_string()));
        self
    }

    pub fn optional(self, key: &str, value: Option<impl ToString>) -> Self {
        match value {
            Some(v) => self.attr(key, v),
            None => self,
        }
    }

    pub fn child(mut self, child: Self) -> Self {
        self.children.push(child);
        self
    }

    pub fn metric(&mut self, key: &str, value: impl ToString) {
        self.metrics
            .get_or_insert_default()
            .push((key.into(), value.to_string()));
    }

    pub(crate) fn get_attr(&self, key: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub(crate) fn get_metric(&self, key: &str) -> Option<&str> {
        self.metrics
            .as_ref()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub fn render(&self, format: ExplainFormat) -> String {
        let mut out = String::new();
        match format {
            ExplainFormat::Text if self.operator == "Execution Profile" => {
                return profile::render(self);
            }
            ExplainFormat::Text if self.operator == "Explain" => {
                for section in &self.children {
                    if !out.is_empty() {
                        out.push('\n');
                    }
                    writeln!(out, "== {} ==", section.operator).unwrap();
                    for child in &section.children {
                        child.write_tree(&mut out, &Self::write_plan);
                    }
                    if section.operator == "Initial Logical Plan"
                        && let Some(trace) = self.get_attr("optimization_trace")
                    {
                        out.push_str("\n== RBO Optimization Trace ==\n");
                        out.push_str(trace);
                    }
                }
                if let Some(choices) = self.get_attr("physical_alternatives") {
                    out.push_str("\n== Physical alternatives ==\n");
                    out.push_str(choices);
                }
                if let Some(sources) = self.get_attr("source_estimates") {
                    if !out.ends_with('\n') {
                        out.push('\n');
                    }
                    out.push_str("\n== Source Estimates (before pushdown) ==");
                    out.push_str(sources);
                }
            }
            ExplainFormat::Text => self.write_tree(&mut out, &Self::write_plan),
            ExplainFormat::Json => self.write_json(&mut out),
        }
        out
    }

    #[stacksafe]
    fn write_json(&self, out: &mut String) {
        fn fields(entries: &[(String, String)], out: &mut String) {
            out.push('{');
            for (i, (key, value)) in entries.iter().enumerate() {
                if i != 0 {
                    out.push(',');
                }
                write_json_str(key, out);
                out.push(':');
                write_json_str(value, out);
            }
            out.push('}');
        }
        out.push_str(r#"{"operator":"#);
        write_json_str(&self.operator, out);
        out.push_str(r#","attributes":"#);
        fields(&self.attributes, out);
        if let Some(metrics) = &self.metrics {
            out.push_str(r#","metrics":"#);
            fields(metrics, out);
        }
        out.push_str(r#","children":["#);
        for (i, child) in self.children.iter().enumerate() {
            if i != 0 {
                out.push(',');
            }
            child.write_json(out);
        }
        out.push_str("]}");
    }

    /// Profiles have multi-line node descriptions but share the plan's branch layout.
    pub fn write_tree(&self, out: &mut String, line: &impl Fn(&Self, &TreePrefix, &mut String)) {
        self.write_node(TreePrefix::default(), out, line);
    }

    /// Writes one plan node line using the standard `EXPLAIN` layout and `pad` prefix.
    pub fn write_plan_line(&self, pad: &TreePrefix, out: &mut String) {
        self.write_plan(pad, out);
    }

    #[stacksafe]
    fn write_node(
        &self,
        pad: TreePrefix,
        out: &mut String,
        line: &impl Fn(&Self, &TreePrefix, &mut String),
    ) {
        line(self, &pad, out);
        for (i, child) in self.children.iter().enumerate() {
            child.write_node(pad.child(i + 1 == self.children.len()), out, line);
        }
    }

    fn write_plan(&self, pad: &TreePrefix, out: &mut String) {
        let op = self.operator.as_str();
        write!(out, "{pad}{op}").unwrap();
        let mut sep = ": ";
        for (key, value) in &self.attributes {
            match (op, key.as_str()) {
                (_, "join_type" | "phase") => {
                    write!(out, " ({value})").unwrap();
                    continue;
                }
                (_, "all") => write!(out, " (all={value})").unwrap(),
                ("CTE" | "SharedCteExec" | "CteRef" | "CteRefExec", "id") => {
                    write!(out, " {value}").unwrap()
                }
                ("TableScan" | "MorselScanExec", "table") => {
                    write!(out, ": {value}").unwrap();
                    sep = " ";
                    continue;
                }
                (_, "exprs" | "predicate" | "alias" | "partitioning") | ("Expand", "schema") => {
                    write!(out, "{sep}{value}").unwrap()
                }
                (_, "rows" | "arrays") => write!(out, "{sep}{value} {key}").unwrap(),
                (_, "grouping_sets") => write!(out, "{sep}{value} grouping sets").unwrap(),
                (_, "ordinality") => write!(out, " WITH ORDINALITY AS {value}").unwrap(),
                (_, "outer_on") => write!(out, " LEFT ON {value}").unwrap(),
                (_, "target") => write!(out, "{sep}target='{value}'").unwrap(),
                _ => write!(out, "{sep}{key}={value}").unwrap(),
            }
            sep = ", ";
        }
        if matches!(op, "CTE" | "SharedCteExec" | "Body") {
            out.push(':');
        }
        out.push('\n');
    }
}
