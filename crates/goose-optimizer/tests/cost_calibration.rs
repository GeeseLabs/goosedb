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

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::join_reorder::JoinCostModel;
use goose_optimizer::test_utils::MockStats;
use goose_optimizer::test_utils::bound_field;
use goose_optimizer::test_utils::join;
use goose_optimizer::test_utils::join_reorder::join_plan_cost;
use goose_optimizer::test_utils::scan;

const MIB: f64 = 1_048_576.;

// Isolate marginal lookup work by holding the build fixed at 64 bytes per entry.
fn probe_price(bytes: f64) -> f64 {
    let rows = bytes / 64.;
    let cost = |probes| JoinCostModel::default().estimate_hash_join_cost(rows, 40, probes, 0., 0);
    (cost(rows) - cost(0.)) / rows
}

#[test]
fn slopes_and_ratios() {
    let model = JoinCostModel::default();
    let cost = |rows, width| model.estimate_hash_join_cost(rows, width, 400_000., 0., 0);
    let hash = model.estimate_hash_join_cost(1., 0, 0., 0., 0);
    let line = cost(1., 64) - cost(1., 0);
    let ratio = probe_price(128. * MIB) / probe_price(MIB);
    assert!((3.0..=5.0).contains(&ratio));
    assert_eq!(
        model.estimate_hash_join_cost(1., 0, 1., 2., 64)
            - model.estimate_hash_join_cost(1., 0, 1., 2., 0),
        2. * line
    );
    assert_eq!(model.estimate_hash_join_cost(0., 0, 0., 0., 0), 0.);
    let mut report = format!(
        "copy64/hash={:.4} probe128MiB/probe1MiB={ratio:.4}\n",
        line / hash
    );
    for width in [16, 144, 384, 512] {
        let base = cost(200_000., width);
        let row = cost(200_001., width) - base;
        let byte = cost(200_000., width + 1) - base;
        assert!(row > 0. && byte > 0.);
        writeln!(report, "{width} B: +row={row:.4} +byte/row={byte:.4}").unwrap();
    }
    insta::assert_snapshot!(report);
}

#[test]
fn continuous_probe_sweep() {
    let mut report = String::new();
    let mut bytes = MIB / 4.;
    loop {
        let price = probe_price(bytes);
        writeln!(report, "{:.3} MiB {price:.4}", bytes / MIB).unwrap();
        if bytes == 512. * MIB {
            break;
        }
        let next = (bytes * 1.5).min(512. * MIB);
        // The marginal price rises by at most two units per natural log of footprint.
        let change = probe_price(next) - price;
        assert!((0.0..=2. * (next / bytes).ln()).contains(&change));
        bytes = next;
    }
    let cache = 32. * MIB;
    assert_eq!(probe_price(cache - 1.), probe_price(cache));
    assert!(probe_price(cache + 1.) > probe_price(cache));
    assert!(probe_price(cache + 1.) - probe_price(cache) <= 2. / cache);
    insta::assert_snapshot!(report);
}

#[test]
fn cache_pressure_breaks_a_close_decision() {
    let wide_build_cheaper = |model: JoinCostModel| {
        model.estimate_hash_join_cost(200_000., 160, 450_000., 0., 0)
            < model.estimate_hash_join_cost(450_000., 16, 200_000., 0., 0)
    };
    let model = JoinCostModel::default();
    assert!(wide_build_cheaper(JoinCostModel {
        llc_bytes: 64 << 20,
        ..model
    }));
    assert!(!wide_build_cheaper(model));
}

#[test]
fn extreme_and_degenerate_inputs_stay_non_negative_and_nan_free() {
    let model = JoinCostModel::default();
    // Empty projection (e.g. COUNT(*)) on 0 rows and on 10^12 rows.
    assert_eq!(Schema::empty().nominal_row_bytes(), 1);
    assert_eq!(model.estimate_hash_join_cost(0., 0, 0., 0., 0), 0.);
    let trillion_empty = model.estimate_hash_join_cost(1e12, 0, 1e12, 0., 0);
    assert!(trillion_empty.is_finite() && trillion_empty > 7e12);
    // Overflowing build footprint must saturate miss fraction to 1.0 instead of Inf/Inf = NaN.
    for (build_rows, width, probe_rows) in [
        (f64::MAX, 384, 1_000.),
        (f64::INFINITY, 384, 0.),
        (f64::INFINITY, 0, 1_000.),
        (-10., 64, -5.),
        (f64::NAN, 64, f64::NAN),
    ] {
        let cost = model.estimate_hash_join_cost(build_rows, width, probe_rows, 0., 0);
        assert!(!cost.is_nan() && cost >= 0., "unexpected cost {cost}");
    }
    let zero_cache = JoinCostModel {
        llc_bytes: 0,
        ..model
    };
    let zc = zero_cache.estimate_hash_join_cost(1_000., 64, 1_000., 1_000., 64);
    assert!(zc.is_finite() && zc > 0.);
}

fn wide_scan() -> LogicalPlan {
    let mut fields = vec![bound_field("ak", DataType::Int64)];
    fields.extend((0..2).map(|i| bound_field(&format!("v{i}"), DataType::Variant)));
    fields.extend((0..13).map(|i| bound_field(&format!("s{i}"), DataType::Utf8)));
    let schema = Schema::new(fields.into_iter().map(|f| f.with_nullable(true)).collect());
    assert_eq!(schema.nominal_row_bytes(), 384);
    LogicalPlan::TableScan(TableScanSpec::new("a", schema))
}

#[test]
fn build_orientation() {
    let stats = MockStats::rows([("a", 200_000), ("b", 400_000)])
        .with_ndvs([("a", "ak", 200_000), ("b", "bk", 400_000)]);
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_why_not("JoinReorder");
    for (a, kind, expected, snapshot) in [
        (wide_scan(), JoinType::Inner, "b", "wide_build_flip"),
        (
            scan("a", &["ak", "av"]),
            JoinType::Inner,
            "a",
            "narrow_build",
        ),
        (wide_scan(), JoinType::Left, "a", "outer_guard"),
    ] {
        let input = join(
            scan("b", &["bk", "bv"]),
            a,
            kind,
            vec![(col("bk"), col("ak"))],
            None,
        );
        let schema = input.schema();
        if kind == JoinType::Inner {
            let cost = join_plan_cost(
                &input,
                Some(&stats),
                &Default::default(),
                &Default::default(),
            );
            let width = schema.nominal_row_bytes();
            assert_eq!(
                cost.work,
                JoinCostModel::default().estimate_hash_join_cost(
                    200_000.,
                    width - 16,
                    400_000.,
                    cost.rows.est_rows,
                    width
                )
            );
        }
        let result = Optimizer::new()
            .optimize_with_trace_options(input, Some(&stats), &options)
            .unwrap();
        assert!(
            !result.has_verify_errors(),
            "{}",
            result.render_trace(&options)
        );
        assert_eq!(result.plan.schema(), schema);
        let mut root = &result.plan;
        while let LogicalPlan::Project { input, .. } = root {
            root = input;
        }
        let LogicalPlan::Join { right, .. } = root else {
            panic!("{root}")
        };
        assert!(matches!(right.as_ref(), LogicalPlan::TableScan(s) if s.table_name == expected));
        insta::assert_snapshot!(snapshot, result.render_trace(&options));
    }
}
