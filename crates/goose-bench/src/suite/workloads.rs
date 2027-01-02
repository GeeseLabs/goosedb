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

use goose_ir::Schema;
use goose_test_utils::comparison::Comparison;

use crate::BenchError;
use crate::suite::BenchReport;
use crate::suite::BenchSuiteKind;

pub struct WorkloadDef<'a> {
    pub name: &'a str,
    pub sql: &'a str,
    pub spill_workload: bool,
}

pub fn benchmark_workloads() -> &'static [WorkloadDef<'static>] {
    &[
        WorkloadDef {
            name: "q01_scan_filter_prune",
            sql: "SELECT SUM(price * discount) AS disc_rev, SUM(qty) AS tot_qty, COUNT(*) AS cnt \
                  FROM fact_events \
                  WHERE event_date >= DATE '2024-01-01' \
                    AND event_date < DATE '2024-07-01' \
                    AND discount BETWEEN 0.03 AND 0.07 \
                    AND qty < 25",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q02_hash_agg_low_ndv",
            sql: "SELECT region_code, status_code, \
                         SUM(qty) AS sum_qty, \
                         SUM(price) AS sum_price, \
                         SUM(price * (1.0 - discount)) AS sum_disc_price, \
                         SUM(price * (1.0 - discount) * (1.0 + tax)) AS sum_charge, \
                         AVG(qty) AS avg_qty, \
                         AVG(price) AS avg_price, \
                         MIN(discount) AS min_disc, \
                         COUNT(*) AS cnt \
                  FROM fact_events \
                  GROUP BY region_code, status_code \
                  ORDER BY region_code, status_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q03_hash_agg_high_ndv_utf8",
            sql: "SELECT sku_id, merchant_key, COUNT(*) AS cnt, SUM(qty) AS tot_qty \
                  FROM fact_events \
                  GROUP BY sku_id, merchant_key \
                  ORDER BY tot_qty DESC, sku_id ASC, merchant_key ASC \
                  LIMIT 50",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q04_join_3way_bitset_topn",
            sql: "SELECT u.country, s.category, \
                         SUM(f.price * (1.0 - f.discount)) AS net_rev, \
                         COUNT(*) AS cnt \
                  FROM fact_events f \
                  JOIN dim_users u ON f.user_id = u.user_id \
                  JOIN dim_skus s ON f.sku_id = s.sku_id \
                  WHERE u.segment = 'ENTERPRISE' \
                    AND s.category IN ('COMPUTE', 'STORAGE', 'ANALYTICS') \
                    AND f.event_date >= DATE '2023-06-01' \
                  GROUP BY u.country, s.category \
                  ORDER BY net_rev DESC, u.country ASC, s.category ASC \
                  LIMIT 20",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q05_join_anti_semi",
            sql: "SELECT f.region_code, COUNT(*) AS valid_cnt, SUM(f.qty) AS valid_qty \
                  FROM fact_events f \
                  LEFT SEMI JOIN dim_users u ON f.user_id = u.user_id AND u.segment IN ('ENTERPRISE', 'MIDMARKET') \
                  LEFT ANTI JOIN blocked_users b ON f.user_id = b.user_id \
                  GROUP BY f.region_code \
                  ORDER BY f.region_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q06_variant_path_agg",
            sql: "SELECT CAST(payload['cat'] AS VARCHAR) AS vcat, \
                         COUNT(*) AS cnt, \
                         SUM(TRY_CAST(CAST(payload['score'] AS VARCHAR) AS BIGINT)) AS sum_score, \
                         AVG(ARRAY_LENGTH(payload['tags'])) AS avg_tags \
                  FROM fact_events \
                  WHERE TRY_CAST(CAST(payload['tier'] AS VARCHAR) AS BIGINT) >= 2 \
                  GROUP BY CAST(payload['cat'] AS VARCHAR) \
                  ORDER BY vcat",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q07_window_partition_rank",
            sql: "SELECT region_code, COUNT(*) AS ranked_rows, SUM(rn) AS sum_rn \
                  FROM ( \
                    SELECT region_code, \
                           ROW_NUMBER() OVER (PARTITION BY region_code ORDER BY price DESC, event_id ASC) AS rn, \
                           SUM(qty) OVER (PARTITION BY region_code ORDER BY event_id ASC) AS running_qty \
                    FROM fact_events \
                    WHERE event_date >= DATE '2025-07-01' \
                  ) w \
                  WHERE rn <= 200 \
                  GROUP BY region_code \
                  ORDER BY region_code",
            spill_workload: false,
        },
        WorkloadDef {
            name: "q08_external_lz4_spill",
            sql: "SELECT f.event_id, f.merchant_key, u.country, f.price \
                  FROM fact_events f \
                  JOIN dim_users u ON f.user_id = u.user_id \
                  WHERE f.event_date >= DATE '2025-01-01' \
                  ORDER BY f.merchant_key DESC, f.event_id ASC",
            spill_workload: true,
        },
    ]
}

/// A bound on the floating-point result columns of one built-in workload whose values depend on
/// the order in which parallel drivers combine partial results. Every other result column, and
/// every column of a workload without an entry, must reproduce exactly across warmup runs,
/// measured iterations and baseline comparisons: integers, decimals, strings and temporal
/// values by their text, and floats bit for bit under SQL equality (all NaNs equal and
/// `-0.0 == 0.0`).
#[derive(Debug, Clone, Copy)]
pub struct FloatTolerance<'a> {
    pub workload: &'a str,
    /// Zero-based result columns that share the bound.
    pub columns: &'a [usize],
    pub comparison: Comparison,
}

/// SUM and AVG over DOUBLE inputs. For n terms, every summation order lies within
/// (n - 1) * 2^-53 * sum(|x|) of the exact sum, so two orders of same-signed terms differ by at
/// most 2 * (n - 1) * 2^-53 of the result: below 1e-9 up to 4.5 million input rows.
const PARALLEL_FLOAT_SUM: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "parallel drivers add DOUBLE partial sums in a nondeterministic order; two \
                    orders of n same-signed terms differ by at most 2(n-1)*2^-53 of the sum, \
                    below 1e-9 up to 4.5 million rows",
};

/// STDDEV_SAMP and CORR. Drivers merge partial counts, means and centered moments in a
/// nondeterministic order, and each merge rounds the shifted moments.
const PARALLEL_MOMENTS: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "parallel drivers merge DOUBLE partial moments in a nondeterministic order; \
                    each merge rounds the shifted mean and centered sums",
};

/// Sums of POWER, EXP and LOG10 results. The platform math library rounds each term, and
/// drivers add the partial sums in a nondeterministic order.
const PARALLEL_TRANSCENDENTAL_SUM: Comparison = Comparison::Relative {
    max: 1e-9,
    justification: "platform math library results are added by parallel drivers in a \
                    nondeterministic order; two orders of n positive terms differ by at most \
                    2(n-1)*2^-53 of the sum",
};

/// Bounded columns of [`benchmark_workloads`].
pub const CORE_FLOAT_TOLERANCES: &[FloatTolerance<'static>] = &[
    // disc_rev
    FloatTolerance {
        workload: "q01_scan_filter_prune",
        columns: &[0],
        comparison: PARALLEL_FLOAT_SUM,
    },
    // sum_price, sum_disc_price, sum_charge and avg_price
    FloatTolerance {
        workload: "q02_hash_agg_low_ndv",
        columns: &[3, 4, 5, 7],
        comparison: PARALLEL_FLOAT_SUM,
    },
    // net_rev
    FloatTolerance {
        workload: "q04_join_3way_bitset_topn",
        columns: &[2],
        comparison: PARALLEL_FLOAT_SUM,
    },
];

/// Bounded columns of the blindspot suite's workloads.
pub const BLINDSPOT_FLOAT_TOLERANCES: &[FloatTolerance<'static>] = &[
    sum_columns("z01_agg_uniform_control", &[2, 3]),
    sum_columns("z02_agg_zipf12", &[2, 3]),
    sum_columns("z03_agg_zipf20_extreme", &[2, 3]),
    sum_columns("z04_agg_null_heavy_50pct", &[2]),
    sum_columns("z05_agg_zipf_str_high_ndv", &[2]),
    sum_columns("z06_join_probe_uniform_control", &[2]),
    sum_columns("z07_join_probe_zipf15", &[2]),
    sum_columns("z08_join_probe_zipf20_left_residual", &[2]),
    sum_columns("z09_join_many_to_many_zipf", &[2]),
    sum_columns("z10_join_null_heavy_anti", &[1]),
    sum_columns("z12_window_zipf15_giant_part", &[1]),
    sum_columns("p01_asof_join_zipf_inner", &[1]),
    sum_columns("p02_asof_join_zipf_left", &[2]),
    sum_columns("p03_range_join_between", &[1]),
    sum_columns("p04_unnest_split_agg", &[2]),
    sum_columns("p05_grouping_sets_cube", &[4]),
    FloatTolerance {
        workload: "p08_approx_distinct_and_moments",
        columns: &[2, 3],
        comparison: PARALLEL_MOMENTS,
    },
    sum_columns("p09_qualify_topk_per_group", &[1]),
    sum_columns("p10_window_sliding_rows_frame", &[0]),
    sum_columns("p11_window_first_last_value", &[1]),
    sum_columns("p12_large_in_list_64", &[1]),
    sum_columns("p13_correlated_scalar_subquery", &[1]),
    sum_columns("p15_pivot_static", &[1, 2, 3, 4, 5, 6, 7, 8]),
    FloatTolerance {
        workload: "f08_math_transcendental_greatest",
        columns: &[0, 1, 2, 3],
        comparison: PARALLEL_TRANSCENDENTAL_SUM,
    },
];

const fn sum_columns(workload: &'static str, columns: &'static [usize]) -> FloatTolerance<'static> {
    FloatTolerance {
        workload,
        columns,
        comparison: PARALLEL_FLOAT_SUM,
    }
}

/// The tolerances of the suite a report ran: a built-in table, or those an external query
/// suite manifest declares.
pub(crate) fn report_tolerances(report: &BenchReport) -> Vec<FloatTolerance<'_>> {
    if let Some(suite) = &report.query_suite {
        suite.tolerances()
    } else if report.suite_kind.as_deref() == Some(BenchSuiteKind::Blindspot.as_str()) {
        BLINDSPOT_FLOAT_TOLERANCES.to_vec()
    } else if report.suite_kind.as_deref() == Some(BenchSuiteKind::FastPaths.as_str()) {
        Vec::new()
    } else {
        CORE_FLOAT_TOLERANCES.to_vec()
    }
}

pub(crate) fn tolerance_for<'a>(
    tolerances: &'a [FloatTolerance<'a>],
    workload: &str,
) -> Option<&'a FloatTolerance<'a>> {
    tolerances.iter().find(|t| t.workload == workload)
}

/// Rejects a tolerance that names an unknown or repeated workload, no column, or no bound.
pub(crate) fn validate_tolerances(
    workloads: &[WorkloadDef<'_>],
    tolerances: &[FloatTolerance<'_>],
) -> exn::Result<(), BenchError> {
    for (index, tolerance) in tolerances.iter().enumerate() {
        let name = tolerance.workload;
        if !workloads.iter().any(|w| w.name == name) {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance names unknown workload {name}"
            )));
        }
        if tolerances[..index].iter().any(|t| t.workload == name) {
            exn::bail!(BenchError::internal(format!(
                "Workload {name} has more than one float tolerance"
            )));
        }
        if tolerance.columns.is_empty() || tolerance.comparison.is_exact() {
            exn::bail!(BenchError::internal(format!(
                "Float tolerance for {name} must name columns and a bound"
            )));
        }
        tolerance
            .comparison
            .validate()
            .map_err(|err| BenchError::internal(format!("Float tolerance for {name}: {err}")))?;
    }
    Ok(())
}

/// Marks the result columns a tolerance bounds, after checking that each holds floats.
pub(crate) fn bounded_columns(
    workload: &str,
    schema: &Schema,
    tolerance: Option<&FloatTolerance<'_>>,
) -> exn::Result<Vec<bool>, BenchError> {
    let mut bounded = vec![false; schema.fields.len()];
    for &column in tolerance.map_or(&[][..], |t| t.columns) {
        match schema.fields.get(column) {
            Some(field) if field.data_type.is_float() => bounded[column] = true,
            Some(field) => exn::bail!(BenchError::internal(format!(
                "Float tolerance for {workload} names column {column} ({}: {}), which is not \
                 floating-point",
                field.name, field.data_type
            ))),
            None => exn::bail!(BenchError::internal(format!(
                "Float tolerance for {workload} names column {column}, but the result has {} \
                 columns",
                schema.fields.len()
            ))),
        }
    }
    Ok(bounded)
}
