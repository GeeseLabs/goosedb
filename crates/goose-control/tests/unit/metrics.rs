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

use std::collections::BTreeSet;

use goose_control::ControlPlane;
use goose_control::metrics::*;
#[test]
fn prometheus_families_have_one_header_and_contiguous_samples() {
    fn check(text: &str) {
        let mut seen = BTreeSet::new();
        let mut family = None;
        let mut family_kind = None;
        let mut typed = false;
        for line in text.lines() {
            if let Some(def) = line.strip_prefix("# HELP ") {
                assert!(family.is_none() || typed, "missing TYPE for {family:?}");
                let (name, help) = def.split_once(' ').unwrap();
                assert!(!help.is_empty());
                assert!(seen.insert(name), "duplicate HELP for {name}");
                family = Some(name);
                family_kind = None;
                typed = false;
            } else if let Some(def) = line.strip_prefix("# TYPE ") {
                let (name, kind) = def.split_once(' ').unwrap();
                assert_eq!(Some(name), family);
                assert!(!typed, "duplicate TYPE for {name}");
                assert!(matches!(kind, "gauge" | "counter" | "histogram"));
                family_kind = Some(kind);
                typed = true;
            } else {
                let name = line.split(['{', ' ']).next().unwrap();
                let current_family = family.expect("sample before HELP");
                let valid_sample = if family_kind == Some("histogram") {
                    matches!(
                        name.strip_prefix(current_family),
                        Some("_bucket" | "_sum" | "_count")
                    )
                } else {
                    name == current_family
                };
                assert!(valid_sample, "interleaved or undocumented sample {line}");
                assert!(typed, "sample before TYPE for {name}");
            }
        }
        assert!(!seen.is_empty() && typed);
    }

    let control = ControlPlane::new(Default::default());
    control.execute_sql("SELECT 1", None).unwrap();
    for id in ["metric-a", "metric-b"] {
        let tenant = goose_ir::TenantTag::new(id, 150).unwrap();
        drop(control.cluster.begin_query_for(tenant));
    }
    let metrics = control.prometheus_metrics();
    check(&metrics);
    for suffix in [
        "weight",
        "active_queries",
        "leased_slots",
        "cpu_seconds_total",
        "io_bytes_total",
        "queries_total",
    ] {
        for tenant in ["metric-a", "metric-b"] {
            assert!(metrics.contains(&format!(r#"goose_tenant_{suffix}{{tenant="{tenant}"}} "#)));
        }
    }

    let mut metrics = String::new();
    let worker = "worker\\name\"with\nnewline";
    write_object_cache_metrics(
        &mut metrics,
        &[
            ("coordinator", String::new(), Default::default()),
            ("worker", worker.into(), Default::default()),
            ("worker", "other".into(), Default::default()),
        ],
    );
    check(&metrics);
    for tier in ["metadata", "scan"] {
        assert!(metrics.contains(&format!(
            "goose_object_cache_{tier}_read_admission_fallbacks{{role=\"coordinator\""
        )));
    }
    assert_eq!(metrics.matches("role=\"coordinator\"").count(), 20);
    assert_eq!(metrics.matches("role=\"worker\"").count(), 40);
    assert_eq!(
        metrics
            .matches(r#"worker="worker\\name\"with\nnewline""#)
            .count(),
        20
    );
}
