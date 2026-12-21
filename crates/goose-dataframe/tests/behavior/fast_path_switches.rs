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

//! Every specialized execution path returns the same TPC-H rows as its generic fallback.
//!
//! Each query runs once with every path enabled, recording which paths it selected. Each
//! selected path is then disabled on its own and the query must return identical rows,
//! in order when the query has an ORDER BY and as a sorted multiset otherwise.

use std::fmt::Write as _;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;

use crate::rows::collect_rows;

const QUERIES: i32 = 22;

type Rows = Vec<Vec<ScalarValue>>;

fn sql(number: i32) -> &'static str {
    goose_sample::lookup_sample_query("tpch", number).unwrap()
}

fn context(drivers: usize, disabled: FastPathSet) -> SessionContext {
    SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_morsel_size(512)
            .with_disabled_fast_paths(disabled),
    )
}

fn run(ctx: &SessionContext, number: i32) -> Rows {
    let call = format!("CALL sample_query('tpch', {number})");
    let output = ctx
        .fork()
        .execute_etl_sql(&call)
        .unwrap_or_else(|err| panic!("{call}: {err:?}"));
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("{call}: expected rows");
    };
    let mut rows = collect_rows(&batches);
    if !sql(number).contains("ORDER BY") {
        rows.sort();
    }
    rows
}

/// Runs every query with all paths enabled and returns its rows and the paths it selected.
fn baseline(drivers: usize) -> Vec<(Rows, FastPathSet)> {
    let ctx = context(drivers, FastPathSet::default());
    (1..=QUERIES)
        .map(|number| {
            let before = ctx.config().fast_paths.selections();
            let rows = run(&ctx, number);
            let selected = ctx.config().fast_paths.selections().since(&before);
            (rows, selected)
        })
        .collect()
}

/// Reruns each query with each path it selected disabled and lists every difference.
fn mismatches(drivers: usize, baseline: &[(Rows, FastPathSet)]) -> Vec<String> {
    let mut found = Vec::new();
    for &path in FastPath::ALL {
        let ctx = context(drivers, FastPathSet::default().with(path));
        for (number, (expected, selected)) in (1..=QUERIES).zip(baseline) {
            if !selected.contains(path) {
                continue;
            }
            let before = ctx.config().fast_paths.selections();
            let actual = run(&ctx, number);
            assert!(
                !ctx.config()
                    .fast_paths
                    .selections()
                    .since(&before)
                    .contains(path),
                "{} ran while disabled in Q{number:02}",
                path.id()
            );
            if &actual != expected {
                found.push(format!(
                    "drivers={drivers} Q{number:02} without {}: {} rows, expected {}",
                    path.id(),
                    actual.len(),
                    expected.len()
                ));
            }
        }
    }
    found
}

#[test]
fn tpch_results_match_with_each_fast_path_disabled() {
    let serial = baseline(1);
    let parallel = baseline(4);
    for (number, ((serial_rows, _), (parallel_rows, _))) in
        (1..=QUERIES).zip(serial.iter().zip(&parallel))
    {
        assert_eq!(
            serial_rows, parallel_rows,
            "Q{number:02} differs across drivers"
        );
    }

    // Parallel selection depends on which morsels each driver steals, so only the
    // serial run is pinned. The parallel run still checks every path it selected.
    let mut report = String::new();
    for (number, (_, selected)) in (1..=QUERIES).zip(&serial) {
        writeln!(report, "== Q{number:02}\n{}", sql(number).trim_end()).unwrap();
        let selected = if selected.is_empty() {
            "none".to_owned()
        } else {
            selected.to_string()
        };
        writeln!(report, "---- fast paths, 1 driver\n{selected}").unwrap();
    }
    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
        omit_expression => true,
    }, {
        insta::assert_snapshot!("fast_path_switches", report);
    });

    let mut found = mismatches(1, &serial);
    found.extend(mismatches(4, &parallel));
    assert!(found.is_empty(), "{}", found.join("\n"));
}
