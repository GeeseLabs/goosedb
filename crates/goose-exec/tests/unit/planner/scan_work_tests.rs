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

use goose_ir::ColumnStatistics;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;

use super::*;

const PROBE_BYTES: u64 = 1 << 30;
const BUILD_BYTES: u64 = 1 << 24;
/// Share of the probe's storage units that hold one key. A power of two keeps products exact.
const UNITS: u64 = 4096;

/// A table known only by its metadata, with one integer column `k`.
struct Footer {
    name: &'static str,
    schema: Schema,
    rows: u64,
    distinct: u64,
    bytes: u64,
}

impl TableSource for Footer {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::ParquetFooter,
        })
    }

    fn estimated_scan_input_bytes(&self, _: Option<&[usize]>, _: &[Expr]) -> Option<u64> {
        Some(self.bytes)
    }

    fn estimated_key_spread(&self, _: &str, _: &[Expr]) -> Option<f64> {
        Some(1.0 / UNITS as f64)
    }

    fn column_stats(&self, _: &str) -> Option<ColumnStatistics> {
        Some(ColumnStatistics {
            null_count: Some(0),
            distinct_count: Some(Estimate::Exact {
                value: self.distinct,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }

    fn plan_morsels(
        &self,
        _: Option<&[usize]>,
        _: &[Expr],
        _: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        unreachable!("the estimate reads metadata only")
    }

    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        unreachable!("the estimate reads metadata only")
    }
}

/// Probe bytes the estimate keeps when `rows` build rows hold `keys` distinct keys.
fn probe_bytes(rows: u64, keys: u64) -> u64 {
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let mut scan = |name: &'static str, rows, distinct, bytes| {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(next_column_id()),
        ]);
        catalog.insert(
            name.into(),
            Arc::new(Footer {
                name,
                schema: schema.clone(),
                rows,
                distinct,
                bytes,
            }),
        );
        LogicalPlan::TableScan(TableScanSpec::new(name, schema))
    };
    let probe = scan("probe", 10_000_000, UNITS, PROBE_BYTES);
    let build = scan("build", rows, keys, BUILD_BYTES);
    let (left, right) = (probe.schema(), build.schema());
    let plan = LogicalPlan::Join {
        condition: Some(col_ref(left.field(0)).eq(col_ref(right.field(0)))),
        schema: left.merge(&right),
        left: Box::new(probe),
        right: Box::new(build),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
    };
    goose_exec::planner::estimate_joined_scan_work(&plan, &catalog, None) - BUILD_BYTES
}

#[test]
fn unique_build_keys_discount_the_probe_up_to_the_metadata_budget() {
    let discounted = |keys| PROBE_BYTES / UNITS * keys;
    // An empty build still discounts the probe conservatively to one key rather than full scan.
    assert_eq!(probe_bytes(0, 0), discounted(1));
    // 64 keys were the former limit, and 91 is a 90-day window with both ends.
    for keys in [1, 64, 65, 91, 768] {
        assert_eq!(probe_bytes(keys, keys), discounted(keys), "{keys} keys");
    }
    // The key list may take three times the Bloom filter's bytes, which double at 260 and 516 keys.
    assert_eq!(probe_bytes(192, 192), discounted(192));
    assert_eq!(probe_bytes(193, 193), PROBE_BYTES);
    assert_eq!(probe_bytes(260, 260), discounted(260));
    assert_eq!(probe_bytes(384, 384), discounted(384));
    assert_eq!(probe_bytes(385, 385), PROBE_BYTES);
    assert_eq!(probe_bytes(516, 516), discounted(516));
    assert_eq!(probe_bytes(769, 769), PROBE_BYTES);
    // No build above 1,024 rows keeps a key list, however large its Bloom filter.
    for keys in [1_025, 2_048, 1_000_000] {
        assert_eq!(probe_bytes(keys, keys), PROBE_BYTES, "{keys} keys");
    }
}

#[test]
fn duplicate_build_rows_count_against_the_metadata_budget() {
    // The runtime filter sizes its key list by build rows before removing duplicates.
    assert_eq!(probe_bytes(192, 91), PROBE_BYTES / UNITS * 91);
    assert_eq!(probe_bytes(193, 91), PROBE_BYTES);
    assert_eq!(probe_bytes(1_000_000, 64), PROBE_BYTES);
}
