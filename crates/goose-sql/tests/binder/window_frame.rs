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

//! Window frame bounds and named window inheritance.

use goose_ir::ErrorCode;
use goose_ir::FrameBound;
use goose_ir::LogicalPlan;
use goose_ir::RangeOffset;
use goose_ir::WindowFrame;

use super::support::bind;
use super::support::bind_error;
use super::support::find_plan;

fn frame(frame: &str) -> Option<WindowFrame> {
    let sql = format!("SELECT SUM(a) OVER (ORDER BY a {frame}) FROM t");
    let plan = bind(&sql);
    let Some(LogicalPlan::Window { window_exprs, .. }) =
        find_plan(&plan, &|p| matches!(p, LogicalPlan::Window { .. }))
    else {
        panic!("{sql}: missing window: {plan:?}");
    };
    window_exprs[0].frame
}

#[test]
fn rows_bounds_cover_the_whole_unsigned_range() {
    use FrameBound::CurrentRow;
    use FrameBound::Following;
    use FrameBound::Preceding;
    use FrameBound::UnboundedFollowing;
    use FrameBound::UnboundedPreceding;
    for (sql, start, end) in [
        ("ROWS UNBOUNDED PRECEDING", UnboundedPreceding, CurrentRow),
        ("ROWS 0 PRECEDING", Preceding(0), CurrentRow),
        ("ROWS CURRENT ROW", CurrentRow, CurrentRow),
        (
            "ROWS BETWEEN 1 PRECEDING AND 2 PRECEDING",
            Preceding(1),
            Preceding(2),
        ),
        (
            "ROWS BETWEEN 18446744073709551615 FOLLOWING AND UNBOUNDED FOLLOWING",
            Following(u64::MAX),
            UnboundedFollowing,
        ),
    ] {
        assert_eq!(frame(sql), Some(WindowFrame::Rows { start, end }), "{sql}");
    }
}

#[test]
fn range_bounds_accept_exact_and_interval_offsets() {
    assert_eq!(
        frame("RANGE BETWEEN 1.5 PRECEDING AND 0 FOLLOWING"),
        Some(WindowFrame::Range {
            start: FrameBound::Preceding(RangeOffset::Exact(15, 1)),
            end: FrameBound::Following(RangeOffset::Exact(0, 0)),
        })
    );
    let sql = "SELECT COUNT(*) OVER (ORDER BY ts RANGE INTERVAL -(-1.5) DAY PRECEDING)
               FROM (VALUES (TIMESTAMP '2024-01-01 00:00:00')) v(ts)";
    let plan = bind(sql);
    let Some(LogicalPlan::Window { window_exprs, .. }) =
        find_plan(&plan, &|p| matches!(p, LogicalPlan::Window { .. }))
    else {
        panic!("{sql}: missing window: {plan:?}");
    };
    assert_eq!(
        window_exprs[0].frame,
        Some(WindowFrame::Range {
            start: FrameBound::Preceding(RangeOffset::Interval {
                months: 0,
                micros: 129_600_000_000,
            }),
            end: FrameBound::CurrentRow,
        })
    );
}

#[test]
fn invalid_frames_have_specific_diagnostics() {
    for (clause, message) in [
        ("ROWS 1 FOLLOWING", "Invalid window frame endpoints"),
        ("ROWS UNBOUNDED FOLLOWING", "Invalid window frame endpoints"),
        (
            "ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING",
            "Invalid window frame endpoints",
        ),
        (
            "ROWS BETWEEN CURRENT ROW AND 1 PRECEDING",
            "Invalid window frame endpoints",
        ),
        (
            "ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW",
            "Invalid window frame endpoints",
        ),
        (
            "ROWS 1.5 PRECEDING",
            "Window offset requires an unsigned integer",
        ),
        (
            "ROWS 'x' PRECEDING",
            "Window offset requires an unsigned integer",
        ),
        (
            "ROWS (1) PRECEDING",
            "Window offset requires an unsigned integer",
        ),
        (
            "ROWS 18446744073709551616 PRECEDING",
            "Window offset requires an unsigned integer",
        ),
        (
            "GROUPS 1 PRECEDING",
            "GROUPS window frames are not supported",
        ),
        ("RANGE 'x' PRECEDING", "RANGE offset must be numeric"),
        (
            "RANGE -1 PRECEDING",
            "RANGE offset must be finite and nonnegative",
        ),
        (
            "RANGE a PRECEDING",
            "RANGE offset must be a numeric or interval constant",
        ),
        (
            "RANGE INTERVAL '1 day' PRECEDING",
            "Interval RANGE offset requires exactly one DATE or TIMESTAMP ORDER BY expression",
        ),
    ] {
        let sql = format!("SELECT SUM(a) OVER (ORDER BY a {clause}) FROM t");
        let error = bind_error(&sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(error.message, message, "{sql}");
    }
}

#[test]
fn named_window_inheritance_rejects_overrides_and_cycles() {
    for (query, message) in [
        (
            "SELECT SUM(a) OVER (w ORDER BY a) FROM t WINDOW w AS (ORDER BY a)",
            "Cannot override clauses of window 'w'",
        ),
        (
            "SELECT SUM(a) OVER (w PARTITION BY a) FROM t WINDOW w AS ()",
            "Cannot override clauses of window 'w'",
        ),
        (
            "SELECT SUM(a) OVER (w) FROM t WINDOW w AS (ORDER BY a ROWS CURRENT ROW)",
            "Cannot override clauses of window 'w'",
        ),
        (
            "SELECT SUM(a) OVER w FROM t WINDOW w AS (w)",
            "Cyclic window reference 'w'",
        ),
        (
            "SELECT SUM(a) OVER w FROM t WINDOW w AS (), W AS ()",
            "Duplicate window 'W'",
        ),
        ("SELECT SUM(a) OVER w FROM t", "Unknown window 'w'"),
        (
            "SELECT SUM(a) OVER w FROM t WINDOW w AS (missing)",
            "Unknown window 'missing'",
        ),
    ] {
        assert_eq!(bind_error(query).message, message, "{query}");
    }
}

#[test]
fn named_window_chains_resolve_in_any_declaration_order() {
    let inherited =
        bind("SELECT SUM(a) OVER w2 FROM t WINDOW w2 AS (w1 ROWS CURRENT ROW), w1 AS (ORDER BY c)");
    let inline = bind("SELECT SUM(a) OVER (ORDER BY c ROWS CURRENT ROW) FROM t");
    let window = |plan: &LogicalPlan| {
        let Some(LogicalPlan::Window { window_exprs, .. }) =
            find_plan(plan, &|p| matches!(p, LogicalPlan::Window { .. }))
        else {
            panic!("missing window: {plan:?}");
        };
        (window_exprs[0].order_by.len(), window_exprs[0].frame)
    };
    assert_eq!(window(&inherited), window(&inline));
}
