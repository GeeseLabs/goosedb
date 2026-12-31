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

//! Collapsible Catalog, Schema, Table, Column, and Local File explorer sidebar.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;

use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Block;
use ratatui::widgets::Borders;
use ratatui::widgets::List;
use ratatui::widgets::ListItem;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr as _;

use crate::repl::CatalogSnapshot;
use crate::repl::ident::split_qualified;
use crate::tui::theme::Theme;
use crate::tui::theme::truncate_ellipsis;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CatalogNodeKind {
    Section,
    Catalog {
        name: String,
    },
    Namespace {
        catalog: String,
        name: String,
    },
    Table {
        full_name: String,
        short_name: String,
        col_count: usize,
    },
    Column {
        name: String,
        data_type: String,
    },
    LocalFile {
        rel_path: String,
        format: String,
    },
}

#[derive(Clone, Debug)]
pub struct CatalogRow {
    pub id: String,
    pub depth: usize,
    pub expandable: bool,
    pub expanded: bool,
    pub label: String,
    pub detail: String,
    pub kind: CatalogNodeKind,
}

#[derive(Clone, Debug)]
pub(crate) enum CatalogAction {
    PreviewSql(String),
    InsertText(String),
    Describe(String),
    Summarize(String),
}

pub struct CatalogExplorer {
    pub visible: bool,
    pub(crate) filter: String,
    pub(crate) filtering: bool,
    expanded: BTreeSet<String>,
    rows: Vec<CatalogRow>,
    pub(crate) selected: usize,
    pub(crate) scroll: usize,
    local_cwd: Option<PathBuf>,
    local_files_loaded: bool,
    local_files: Vec<(String, String)>,
    snapshot: CatalogSnapshot,
}

impl Default for CatalogExplorer {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogExplorer {
    pub(crate) fn new() -> Self {
        let mut expanded = BTreeSet::new();
        expanded.insert("cat:sample".to_owned());
        expanded.insert("cat:main".to_owned());
        expanded.insert("cat:default".to_owned());
        expanded.insert("ns:sample.tpch".to_owned());
        Self {
            visible: false,
            filter: String::new(),
            filtering: false,
            expanded,
            rows: Vec::new(),
            selected: 0,
            scroll: 0,
            local_cwd: None,
            local_files_loaded: false,
            local_files: Vec::new(),
            snapshot: CatalogSnapshot::default(),
        }
    }

    pub(crate) fn update(&mut self, snapshot: CatalogSnapshot, cwd: Option<&Path>) {
        // Auto-expand top-level catalogs if only a few exist.
        if snapshot.databases.len() <= 4 {
            for db in &snapshot.databases {
                self.expanded.insert(format!("cat:{db}"));
            }
        }
        self.snapshot = snapshot;
        let next_cwd = cwd.map(Path::to_path_buf);
        if self.local_cwd != next_cwd {
            self.local_cwd = next_cwd;
            self.local_files.clear();
            self.local_files_loaded = false;
        }
        // Avoid synchronous directory walks while the sidebar is hidden (the default at TUI
        // startup) and avoid re-scanning unchanged directories on every DDL catalog refresh.
        if self.visible && !self.local_files_loaded {
            self.load_local_files();
        }
        self.rebuild();
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn set_local_files_from_scan(
        &mut self,
        cwd: &Path,
        scan: &crate::local_scan::LocalFilesResponse,
    ) {
        self.local_cwd = Some(cwd.to_path_buf());
        self.local_files = local_files_from_scan(scan);
        self.local_files_loaded = true;
        self.rebuild();
    }

    pub(crate) fn refresh_local_files(&mut self) {
        self.local_files_loaded = false;
        if self.visible {
            self.load_local_files();
            self.rebuild();
        }
    }

    fn load_local_files(&mut self) {
        self.local_files = self
            .local_cwd
            .as_deref()
            .map(discover_local_files)
            .unwrap_or_default();
        self.local_files_loaded = true;
    }

    pub(crate) fn set_filter(&mut self, filter: String) {
        self.filter = filter;
        self.rebuild();
    }

    pub(crate) fn toggle_visible(&mut self) {
        self.visible = !self.visible;
        if self.visible && !self.local_files_loaded {
            self.load_local_files();
            self.rebuild();
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn local_files_loaded(&self) -> bool {
        self.local_files_loaded
    }

    #[cfg(feature = "test-utils")]
    pub fn local_file_count(&self) -> usize {
        self.local_files.len()
    }

    #[cfg(feature = "test-utils")]
    pub fn selected_row(&self) -> Option<&CatalogRow> {
        self.rows.get(self.selected)
    }

    pub(crate) fn move_up(&mut self) {
        if self.selected > 0 {
            self.selected -= 1;
        }
    }

    pub(crate) fn move_down(&mut self) {
        if self.selected + 1 < self.rows.len() {
            self.selected += 1;
        }
    }

    pub(crate) fn scroll_up(&mut self, n: usize) {
        self.selected = self.selected.saturating_sub(n);
    }

    pub(crate) fn scroll_down(&mut self, n: usize) {
        if !self.rows.is_empty() {
            self.selected = (self.selected + n).min(self.rows.len() - 1);
        }
    }

    pub(crate) fn toggle_expand(&mut self) {
        let Some(row) = self.rows.get(self.selected).cloned() else {
            return;
        };
        if !row.expandable {
            return;
        }
        if !self.expanded.remove(&row.id) {
            self.expanded.insert(row.id);
        }
        self.rebuild();
    }

    pub(crate) fn expand_selected(&mut self) {
        let Some(row) = self.rows.get(self.selected).cloned() else {
            return;
        };
        if row.expandable && self.expanded.insert(row.id) {
            self.rebuild();
        }
    }

    pub(crate) fn collapse_selected(&mut self) {
        let Some(row) = self.rows.get(self.selected).cloned() else {
            return;
        };
        if row.expandable && self.expanded.remove(&row.id) {
            self.rebuild();
            return;
        }
        // Jump to parent node if already collapsed or a leaf.
        if row.depth > 0 {
            for idx in (0..self.selected).rev() {
                if self.rows[idx].depth < row.depth {
                    self.selected = idx;
                    break;
                }
            }
        }
    }

    pub(crate) fn activate_selected(&mut self) -> Option<CatalogAction> {
        let row = self.rows.get(self.selected)?.clone();
        match row.kind {
            CatalogNodeKind::Catalog { .. } | CatalogNodeKind::Namespace { .. } => {
                self.toggle_expand();
                None
            }
            CatalogNodeKind::Table { full_name, .. } => Some(CatalogAction::PreviewSql(format!(
                "SELECT * FROM {full_name} LIMIT 100;"
            ))),
            CatalogNodeKind::Column { name, .. } => Some(CatalogAction::InsertText(name)),
            CatalogNodeKind::LocalFile { rel_path, .. } => {
                let escaped = rel_path.replace('\'', "''");
                Some(CatalogAction::PreviewSql(format!(
                    "SELECT * FROM '{escaped}' LIMIT 100;"
                )))
            }
            CatalogNodeKind::Section => None,
        }
    }

    pub(crate) fn insert_selected(&self) -> Option<CatalogAction> {
        let row = self.rows.get(self.selected)?;
        match &row.kind {
            CatalogNodeKind::Table { full_name, .. } => {
                Some(CatalogAction::InsertText(full_name.clone()))
            }
            CatalogNodeKind::Column { name, .. } => Some(CatalogAction::InsertText(name.clone())),
            CatalogNodeKind::LocalFile { rel_path, .. } => {
                let escaped = rel_path.replace('\'', "''");
                Some(CatalogAction::InsertText(format!("'{escaped}'")))
            }
            CatalogNodeKind::Catalog { name } => Some(CatalogAction::InsertText(name.clone())),
            CatalogNodeKind::Namespace { catalog, name } => {
                Some(CatalogAction::InsertText(format!("{catalog}.{name}")))
            }
            CatalogNodeKind::Section => None,
        }
    }

    pub(crate) fn describe_selected(&self) -> Option<CatalogAction> {
        let row = self.rows.get(self.selected)?;
        match &row.kind {
            CatalogNodeKind::Table { full_name, .. } => {
                Some(CatalogAction::Describe(full_name.clone()))
            }
            CatalogNodeKind::LocalFile { rel_path, .. } => {
                let escaped = rel_path.replace('\'', "''");
                Some(CatalogAction::Describe(format!("'{escaped}'")))
            }
            _ => None,
        }
    }

    pub(crate) fn summarize_selected(&self) -> Option<CatalogAction> {
        let row = self.rows.get(self.selected)?;
        match &row.kind {
            CatalogNodeKind::Table { full_name, .. } => {
                Some(CatalogAction::Summarize(full_name.clone()))
            }
            CatalogNodeKind::LocalFile { rel_path, .. } => {
                let escaped = rel_path.replace('\'', "''");
                Some(CatalogAction::Summarize(format!("'{escaped}'")))
            }
            _ => None,
        }
    }

    pub(crate) fn click_row(&mut self, rel_y: usize) {
        let idx = self.scroll + rel_y;
        if idx < self.rows.len() {
            self.selected = idx;
        }
    }

    fn rebuild(&mut self) {
        let prev_id = self.rows.get(self.selected).map(|r| r.id.clone());
        let filter = self.filter.trim().to_ascii_lowercase();
        let has_filter = !filter.is_empty();
        let mut out = Vec::new();

        // Group tables into catalog -> optional namespace -> tables.
        type NsMap = BTreeMap<Option<String>, Vec<String>>;
        let mut by_catalog: BTreeMap<String, NsMap> = BTreeMap::new();
        for db in &self.snapshot.databases {
            by_catalog.entry(db.clone()).or_default();
        }
        for table in &self.snapshot.tables {
            let parts = split_qualified(table);
            let (cat, ns) = match parts.as_slice() {
                [c, n, _t] => (c.clone(), Some(n.clone())),
                [c, _t] => (c.clone(), None),
                _ => ("main".to_owned(), None),
            };
            by_catalog
                .entry(cat)
                .or_default()
                .entry(ns)
                .or_default()
                .push(table.clone());
        }

        for (cat, namespaces) in by_catalog {
            let cat_id = format!("cat:{cat}");
            let mut cat_children = Vec::new();
            let cat_expanded = has_filter || self.expanded.contains(&cat_id);
            let mut total_tables = 0usize;

            for (ns_opt, tables) in namespaces {
                if let Some(ns) = ns_opt {
                    let ns_id = format!("ns:{cat}.{ns}");
                    let ns_expanded = has_filter || self.expanded.contains(&ns_id);
                    let mut ns_rows = Vec::new();
                    for full_name in &tables {
                        if let Some(t_rows) = self.build_table_rows(full_name, 2, &filter) {
                            total_tables += 1;
                            ns_rows.extend(t_rows);
                        }
                    }
                    if !ns_rows.is_empty() || (!has_filter && !tables.is_empty()) {
                        cat_children.push(CatalogRow {
                            id: ns_id.clone(),
                            depth: 1,
                            expandable: true,
                            expanded: ns_expanded,
                            label: ns.clone(),
                            detail: format!("({})", tables.len()),
                            kind: CatalogNodeKind::Namespace {
                                catalog: cat.clone(),
                                name: ns,
                            },
                        });
                        if ns_expanded {
                            cat_children.extend(ns_rows);
                        }
                    }
                } else {
                    for full_name in &tables {
                        if let Some(t_rows) = self.build_table_rows(full_name, 1, &filter) {
                            total_tables += 1;
                            cat_children.extend(t_rows);
                        }
                    }
                }
            }

            let cat_matches = has_filter && cat.to_ascii_lowercase().contains(&filter);
            if has_filter && cat_children.is_empty() && !cat_matches {
                continue;
            }
            let has_children = !cat_children.is_empty();
            out.push(CatalogRow {
                id: cat_id,
                depth: 0,
                expandable: has_children,
                expanded: cat_expanded && has_children,
                label: cat.clone(),
                detail: if total_tables > 0 {
                    format!("{total_tables}")
                } else {
                    String::new()
                },
                kind: CatalogNodeKind::Catalog { name: cat },
            });
            if cat_expanded {
                out.extend(cat_children);
            }
        }

        // Local data files section.
        let matching_files: Vec<&(String, String)> = self
            .local_files
            .iter()
            .filter(|(p, _)| !has_filter || p.to_ascii_lowercase().contains(&filter))
            .collect();
        if !matching_files.is_empty() {
            out.push(CatalogRow {
                id: "sec:local_files".to_owned(),
                depth: 0,
                expandable: false,
                expanded: true,
                label: "LOCAL FILES".to_owned(),
                detail: format!("{}", matching_files.len()),
                kind: CatalogNodeKind::Section,
            });
            for (path, fmt) in matching_files {
                out.push(CatalogRow {
                    id: format!("file:{path}"),
                    depth: 1,
                    expandable: false,
                    expanded: false,
                    label: path.clone(),
                    detail: fmt.clone(),
                    kind: CatalogNodeKind::LocalFile {
                        rel_path: path.clone(),
                        format: fmt.clone(),
                    },
                });
            }
        }

        self.rows = out;
        if let Some(id) = prev_id
            && let Some(pos) = self.rows.iter().position(|r| r.id == id)
        {
            self.selected = pos;
        } else if self.rows.is_empty() {
            self.selected = 0;
        } else {
            self.selected = self.selected.min(self.rows.len() - 1);
        }
    }

    fn build_table_rows(
        &self,
        full_name: &str,
        depth: usize,
        filter: &str,
    ) -> Option<Vec<CatalogRow>> {
        let short_name = self.snapshot.short_name(full_name).to_owned();
        let cols = self
            .snapshot
            .column_types_by_table
            .get(full_name)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let has_filter = !filter.is_empty();
        let table_matches = !has_filter
            || full_name.to_ascii_lowercase().contains(filter)
            || short_name.to_ascii_lowercase().contains(filter);
        let matching_cols: Vec<&(String, String)> = cols
            .iter()
            .filter(|(c, _)| {
                !has_filter || table_matches || c.to_ascii_lowercase().contains(filter)
            })
            .collect();
        if has_filter && !table_matches && matching_cols.is_empty() {
            return None;
        }
        let table_id = format!("tbl:{full_name}");
        let expanded = (has_filter && !table_matches) || self.expanded.contains(&table_id);
        let mut rows = vec![CatalogRow {
            id: table_id,
            depth,
            expandable: !cols.is_empty(),
            expanded,
            label: short_name.clone(),
            detail: if cols.is_empty() {
                String::new()
            } else {
                format!("({})", cols.len())
            },
            kind: CatalogNodeKind::Table {
                full_name: full_name.to_owned(),
                short_name,
                col_count: cols.len(),
            },
        }];
        if expanded {
            for (col_name, col_type) in matching_cols {
                rows.push(CatalogRow {
                    id: format!("col:{full_name}.{col_name}"),
                    depth: depth + 1,
                    expandable: false,
                    expanded: false,
                    label: col_name.clone(),
                    detail: col_type.clone(),
                    kind: CatalogNodeKind::Column {
                        name: col_name.clone(),
                        data_type: col_type.clone(),
                    },
                });
            }
        }
        Some(rows)
    }

    pub(crate) fn render(
        &mut self,
        frame: &mut Frame<'_>,
        area: Rect,
        theme: Theme,
        focused: bool,
    ) {
        let block = Block::default()
            .borders(Borders::ALL)
            .border_style(theme.border_style(focused))
            .style(Style::default().bg(theme.rail_bg))
            .title(Span::styled(" CATALOG ", theme.title_style(focused)))
            .title_bottom(
                Line::from(Span::styled(
                    " ↵ Prev · i Ins · / Find ",
                    theme.muted_style(),
                ))
                .right_aligned(),
            );
        let inner = block.inner(area);
        frame.render_widget(block, area);
        if inner.width == 0 || inner.height == 0 {
            return;
        }

        let (filter_area, list_area) = if self.filtering || !self.filter.is_empty() {
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([Constraint::Length(1), Constraint::Min(1)])
                .split(inner);
            (Some(chunks[0]), chunks[1])
        } else {
            (None, inner)
        };

        if let Some(fa) = filter_area {
            let cursor = if self.filtering { "▏" } else { "" };
            let filter_line = Line::from(vec![
                Span::styled(
                    " /",
                    Style::default()
                        .fg(theme.accent)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled(
                    format!("{}{cursor}", self.filter),
                    Style::default().fg(theme.ink),
                ),
            ]);
            frame.render_widget(
                Paragraph::new(filter_line).style(Style::default().bg(theme.surface)),
                fa,
            );
        }

        let visible_h = usize::from(list_area.height);
        if visible_h == 0 {
            return;
        }
        if self.selected < self.scroll {
            self.scroll = self.selected;
        } else if self.selected >= self.scroll + visible_h {
            self.scroll = self.selected + 1 - visible_h;
        }

        if self.rows.is_empty() {
            let empty = Paragraph::new(Span::styled("  (no tables)", theme.muted_style()))
                .style(Style::default().bg(theme.rail_bg));
            frame.render_widget(empty, list_area);
            return;
        }

        let max_w = usize::from(list_area.width);
        let items: Vec<ListItem<'_>> = self
            .rows
            .iter()
            .enumerate()
            .skip(self.scroll)
            .take(visible_h)
            .map(|(idx, row)| {
                let is_sel = focused && idx == self.selected;
                let indent = "  ".repeat(row.depth);
                let glyph = match &row.kind {
                    CatalogNodeKind::Section => "── ",
                    CatalogNodeKind::Column { .. } => "· ",
                    CatalogNodeKind::LocalFile { .. } => "◇ ",
                    _ if row.expandable && row.expanded => "▾ ",
                    _ if row.expandable => "▸ ",
                    _ => "  ",
                };
                let label_style = if is_sel {
                    theme.selected_style().add_modifier(Modifier::BOLD)
                } else if theme.is_mono() {
                    match &row.kind {
                        CatalogNodeKind::Section | CatalogNodeKind::Catalog { .. } => {
                            Style::default().add_modifier(Modifier::BOLD)
                        }
                        CatalogNodeKind::Column { .. } => {
                            Style::default().add_modifier(Modifier::DIM)
                        }
                        _ => Style::default(),
                    }
                } else {
                    match &row.kind {
                        CatalogNodeKind::Section => Style::default()
                            .fg(theme.ink_muted)
                            .add_modifier(Modifier::BOLD),
                        CatalogNodeKind::Catalog { .. } => {
                            Style::default().fg(theme.ink).add_modifier(Modifier::BOLD)
                        }
                        CatalogNodeKind::Namespace { .. } => Style::default().fg(theme.info),
                        CatalogNodeKind::Table { .. } => Style::default().fg(theme.ok),
                        CatalogNodeKind::Column { .. } => Style::default().fg(theme.ink_secondary),
                        CatalogNodeKind::LocalFile { .. } => Style::default().fg(theme.warn),
                    }
                };
                let detail_style = if is_sel {
                    theme.selected_style()
                } else {
                    theme.muted_style()
                };
                let prefix = format!(" {indent}{glyph}");
                let detail_str = if row.detail.is_empty() {
                    String::new()
                } else {
                    format!(" {}", row.detail)
                };
                let avail_label = max_w
                    .saturating_sub(prefix.width())
                    .saturating_sub(detail_str.width());
                let label = truncate_ellipsis(&row.label, avail_label);
                let used = prefix.width() + label.width() + detail_str.width();
                let gap = " ".repeat(max_w.saturating_sub(used));
                let row_bg = if is_sel {
                    theme.selected_style()
                } else {
                    Style::default().bg(theme.rail_bg)
                };
                let line = Line::from(vec![
                    Span::styled(prefix, detail_style),
                    Span::styled(label, label_style),
                    Span::styled(gap, row_bg),
                    Span::styled(detail_str, detail_style),
                ]);
                ListItem::new(line).style(row_bg)
            })
            .collect();

        frame.render_widget(
            List::new(items).style(Style::default().bg(theme.rail_bg)),
            list_area,
        );
    }
}

fn local_files_from_scan(scan: &crate::local_scan::LocalFilesResponse) -> Vec<(String, String)> {
    scan.files
        .iter()
        .take(30)
        .map(|entry| (entry.rel_path.clone(), entry.kind.to_ascii_lowercase()))
        .collect()
}

fn discover_local_files(dir: &Path) -> Vec<(String, String)> {
    let scan = crate::local_scan::scan_local_data_files(dir);
    local_files_from_scan(&scan)
}
