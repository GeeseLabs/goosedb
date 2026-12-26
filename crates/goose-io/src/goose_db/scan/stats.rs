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

use super::CachedNdv;
use super::GooseTableSource;
use super::SortedStripeBounds;
use super::scalar_to_ordered_i128;
use crate::goose_db::schema::TableHll;
use crate::goose_db::stripe::DistinctCount;

impl GooseTableSource {
    fn compute_column_ndv(&self, index: usize) -> Option<CachedNdv> {
        use goose_ir::ScalarValue;
        use goose_ir::stats::Estimate;
        use goose_ir::stats::Provenance;

        let total_rows = self.total_rows;
        let summary = self.column_summaries.get(index)?;
        let non_null_rows = total_rows.saturating_sub(summary.null_count);
        let has_null = summary.null_count > 0;
        let integer = |v: &ScalarValue| match v {
            ScalarValue::Date32(n) => Some(i128::from(*n)),
            _ => v.as_integer(),
        };

        let is_const = summary.min_value().is_some_and(|lo| {
            !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                && summary.max_value() == Some(lo)
        });
        if non_null_rows == 0 {
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: u64::from(has_null),
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: 0,
                    source: Provenance::NativeCatalog,
                },
            });
        }
        if is_const {
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: 1 + u64::from(has_null),
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: 1,
                    source: Provenance::NativeCatalog,
                },
            });
        }

        let span = summary
            .min_value()
            .and_then(integer)
            .zip(summary.max_value().and_then(integer))
            .and_then(|(lo, hi)| crate::stats::integer_domain_span(lo, hi));
        let non_null_limit = span.unwrap_or(non_null_rows).min(non_null_rows);
        let incl_limit = non_null_limit
            .saturating_add(u64::from(has_null))
            .min(total_rows);

        // 1. Single-stripe tables with an exact per-stripe distinct count know the exact table NDV
        //    directly without HLL estimation error (e.g. small dimension tables).
        let num_stripes = self.total_stripes();
        if num_stripes == 1
            && let Ok(sv) = self.stripe_at(0)
            && let Ok(col) = sv.column(index)
            && let Some(DistinctCount::Exact(exact_nn)) = col.distinct_count()
        {
            let nn = exact_nn.clamp(1, non_null_limit.max(1));
            let inc = nn
                .saturating_add(u64::from(has_null))
                .min(incl_limit.max(1));
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: inc,
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: nn,
                    source: Provenance::NativeCatalog,
                },
            });
        }

        // 2. For multi-stripe tables, probe up to 4 stripes for exact per-stripe distinct counts:
        //    the table NDV is mathematically >= max(stripe exact NDV), and when that lower bound
        //    reaches `non_null_limit` (e.g. integer FK covering its full domain span), the table
        //    NDV is proven exact.
        let mut max_stripe_exact = 0u64;
        for s_idx in 0..num_stripes.min(4) {
            if let Ok(sv) = self.stripe_at(s_idx)
                && let Ok(col) = sv.column(index)
                && let Some(DistinctCount::Exact(n)) = col.distinct_count()
            {
                max_stripe_exact = max_stripe_exact.max(n);
                if max_stripe_exact >= non_null_limit {
                    break;
                }
            }
        }
        if max_stripe_exact > 0 && max_stripe_exact >= non_null_limit {
            let nn = non_null_limit.max(1);
            let inc = nn
                .saturating_add(u64::from(has_null))
                .min(incl_limit.max(1));
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: inc,
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: nn,
                    source: Provenance::NativeCatalog,
                },
            });
        }

        if let Some(hll) = &summary.hll
            && let Some(est) = TableHll::estimate_slice(&hll.regs)
        {
            let nn_point = est.max(max_stripe_exact).clamp(1, non_null_limit.max(1));
            // Align with Parquet's dictionary-group NDV semantics: high-cardinality keys
            // (> MAX_DICT_CARD) and near-unique columns report `Estimate::Upper { limit }`
            // for integer/date spans and `None` for non-integer columns.
            if nn_point > 4_096 || nn_point.saturating_mul(10) >= non_null_rows.saturating_mul(8) {
                if span.is_some() {
                    return Some(CachedNdv {
                        including_null: Estimate::Upper {
                            limit: incl_limit,
                            source: Provenance::NativeCatalog,
                        },
                        non_null: Estimate::Upper {
                            limit: non_null_limit,
                            source: Provenance::NativeCatalog,
                        },
                    });
                }
                return None;
            }
            let inc_point = nn_point
                .saturating_add(u64::from(has_null))
                .min(incl_limit.max(1));
            return Some(CachedNdv {
                including_null: Estimate::Capped {
                    point: inc_point,
                    point_source: Provenance::Distribution,
                    limit: incl_limit,
                    limit_source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Capped {
                    point: nn_point,
                    point_source: Provenance::Distribution,
                    limit: non_null_limit,
                    limit_source: Provenance::NativeCatalog,
                },
            });
        }
        if span.is_some() {
            return Some(CachedNdv {
                including_null: Estimate::Upper {
                    limit: incl_limit,
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Upper {
                    limit: non_null_limit,
                    source: Provenance::NativeCatalog,
                },
            });
        }
        None
    }

    fn compute_sorted_stripe_bounds(&self, index: usize) -> Option<SortedStripeBounds> {
        let num_stripes = self.total_stripes();
        if num_stripes < 8 {
            return None;
        }
        let mut mins = Vec::with_capacity(num_stripes);
        let mut maxs = Vec::with_capacity(num_stripes);
        let mut prefix_pages = Vec::with_capacity(num_stripes + 1);
        prefix_pages.push(0u64);
        let mut prev_lo = i128::MIN;
        let mut prev_hi = i128::MIN;
        for s_idx in 0..num_stripes {
            let sv = self.stripe_at(s_idx).ok()?;
            let col = sv.column(index).ok()?;
            let st = col.stats(&self.schema.field(index).data_type).ok()?;
            let lo = scalar_to_ordered_i128(st.min.as_ref()?)?;
            let hi = scalar_to_ordered_i128(st.max.as_ref()?)?;
            if lo > hi || (s_idx > 0 && (lo < prev_lo || hi < prev_hi)) {
                return None;
            }
            prev_lo = lo;
            prev_hi = hi;
            mins.push(lo);
            maxs.push(hi);
            let mut p_cnt = 0u64;
            for c_idx in 0..sv.num_columns() {
                if let Ok(p) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                    p_cnt = u64::from(p.page_count);
                    break;
                }
            }
            prefix_pages.push(prefix_pages.last().copied().unwrap_or(0) + p_cnt);
        }
        if mins[0] >= mins[num_stripes - 1] || maxs[0] >= maxs[num_stripes - 1] {
            return None;
        }
        Some(SortedStripeBounds {
            mins,
            maxs,
            prefix_pages,
        })
    }

    pub(crate) fn sorted_stripe_bounds(&self, index: usize) -> Option<&SortedStripeBounds> {
        self.sorted_bounds_cache
            .get(index)?
            .get_or_init(|| self.compute_sorted_stripe_bounds(index))
            .as_ref()
    }

    pub(super) fn cached_ndv(&self, index: usize) -> Option<CachedNdv> {
        *self
            .ndv_cache
            .get(index)?
            .get_or_init(|| self.compute_column_ndv(index))
    }
}
