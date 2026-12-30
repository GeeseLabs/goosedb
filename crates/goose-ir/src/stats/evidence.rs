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

//! Evidence supplied by a statistics source. A costing value can be used to
//! rank plans; only a measured exact value or a proven cap bounds the domain.
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Provenance {
    Unspecified,
    Catalog,
    ColumnRange,
    ParquetFooter,
    StageMetadata,
    StageFallback,
    IcebergSummary,
    IcebergManifestList,
    IcebergDataFiles,
    MemoryBatches,
    GeneratedRows,
    SourceMatching,
    DefaultBase,
    Unfiltered,
    Distribution,
    LiteralOverNdv,
    PredicateDefault,
    Mixed,
    MixedDefault,
    UniformJoin,
    KeyDomain,
    InputRowProduct,
    GroupDomain,
    Limit,
    Logical,
    DefaultFloor,
    NativeCatalog,
    LiteralDomain,
    /// Filtered rows measured by evaluating the predicate on a bounded sample.
    SampledFilter,
    IcebergTheta {
        snapshot: i64,
    },
}

impl Provenance {
    pub(crate) fn combine(self, previous: Option<Self>) -> Self {
        match previous {
            None => self,
            Some(p) if p == self => self,
            Some(p) if self.uses_default() || p.uses_default() => Self::MixedDefault,
            Some(_) => Self::Mixed,
        }
    }

    pub fn uses_default(self) -> bool {
        matches!(
            self,
            Self::StageFallback
                | Self::UniformJoin
                | Self::DefaultBase
                | Self::DefaultFloor
                | Self::PredicateDefault
                | Self::MixedDefault
        )
    }
}

impl fmt::Display for Provenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unspecified => f.write_str("unspecified"),
            Self::Catalog => f.write_str("catalog"),
            Self::ColumnRange => f.write_str("column-range"),
            Self::IcebergSummary => f.write_str("iceberg-snapshot-summary"),
            Self::IcebergManifestList => f.write_str("iceberg-manifest-list"),
            Self::IcebergDataFiles => f.write_str("iceberg-data-files"),
            Self::MemoryBatches => f.write_str("memory-batches"),
            Self::GeneratedRows => f.write_str("generated-rows"),
            Self::SourceMatching => f.write_str("source:matching-rows"),
            Self::DefaultBase => f.write_str("default:base-rows"),
            Self::Unfiltered => f.write_str("unfiltered"),
            Self::Distribution => f.write_str("stats:column-distribution"),
            Self::LiteralOverNdv => f.write_str("derived:literal-domain-over-ndv"),
            Self::PredicateDefault => f.write_str("default:predicate-selectivity"),
            Self::MixedDefault => f.write_str("mixed:statistics-and-default"),
            Self::Mixed => f.write_str("mixed:predicate-statistics"),
            Self::UniformJoin => f.write_str("default:max-base-selectivity"),
            Self::KeyDomain => f.write_str("derived:key-domain"),
            Self::InputRowProduct => f.write_str("bound:input-row-product"),
            Self::GroupDomain => f.write_str("bound:groups-by-source-rows"),
            Self::Limit => f.write_str("derived:limit"),
            Self::Logical => f.write_str("derived:logical-cardinality"),
            Self::DefaultFloor => f.write_str("default:one-row-floor"),
            Self::NativeCatalog => f.write_str("native-catalog"),
            Self::StageMetadata => f.write_str("stage-file-counts"),
            Self::StageFallback => f.write_str("default:stage-rows-per-file"),
            Self::ParquetFooter => f.write_str("parquet-footer"),
            Self::LiteralDomain => f.write_str("literal-domain"),
            Self::SampledFilter => f.write_str("sample:filtered-rows"),
            Self::IcebergTheta { snapshot } => write!(f, "iceberg-theta,snapshot={snapshot}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Estimate<T> {
    Exact {
        value: T,
        source: Provenance,
    },
    Point {
        value: T,
        source: Provenance,
    },
    Upper {
        limit: T,
        source: Provenance,
    },
    /// A model of a filtered domain with an independently proven cap.
    Capped {
        point: T,
        point_source: Provenance,
        limit: T,
        limit_source: Provenance,
    },
    Sketch {
        point: T,
        interval: Option<(T, T)>,
        source: Provenance,
    },
}

impl Estimate<u64> {
    /// Widen integer counts for costing. Preserve hard upper bounds by rounding
    /// outward when the source integer cannot be represented exactly in f64.
    pub fn as_rows(self) -> Estimate<f64> {
        let upper = |n: u64| {
            let x = n as f64;
            if (x as u128) < u128::from(n) {
                x.next_up()
            } else {
                x
            }
        };
        match self {
            Self::Exact { value, source } if (value as f64) as u128 != u128::from(value) => {
                Estimate::Capped {
                    point: value as f64,
                    point_source: source,
                    limit: upper(value),
                    limit_source: source,
                }
            }
            Self::Exact { value, source } => Estimate::Exact {
                value: value as f64,
                source,
            },
            Self::Point { value, source } => Estimate::Point {
                value: value as f64,
                source,
            },
            Self::Upper { limit, source } => Estimate::Upper {
                limit: upper(limit),
                source,
            },
            Self::Capped {
                point,
                point_source,
                limit,
                limit_source,
            } => Estimate::Capped {
                point: point as f64,
                point_source,
                limit: upper(limit),
                limit_source,
            },
            Self::Sketch {
                point,
                interval,
                source,
            } => Estimate::Sketch {
                point: point as f64,
                interval: interval.map(|(lo, hi)| {
                    let x = lo as f64;
                    let lower = if x as u128 > u128::from(lo) {
                        x.next_down()
                    } else {
                        x
                    };
                    (lower, upper(hi))
                }),
                source,
            },
        }
    }
}

impl<T: Copy> Estimate<T> {
    pub fn source(self) -> Provenance {
        match self {
            Self::Exact { source, .. }
            | Self::Point { source, .. }
            | Self::Upper { source, .. }
            | Self::Sketch { source, .. } => source,
            Self::Capped { point_source, .. } => point_source,
        }
    }

    /// Observed or modeled point, when the evidence supplies one.
    pub fn point(self) -> Option<T> {
        match self {
            Self::Upper { .. } => None,
            _ => Some(self.costing_value()),
        }
    }

    /// Legacy scalar used by existing cost formulas. An upper bound on NDV in
    /// the denominator of a join formula can underestimate the output rows.
    pub fn costing_value(self) -> T {
        match self {
            Self::Exact { value, .. } | Self::Point { value, .. } => value,
            Self::Upper { limit, .. } => limit,
            Self::Capped { point, .. } | Self::Sketch { point, .. } => point,
        }
    }

    pub fn upper_bound(self) -> Option<T> {
        self.certificate().map(|(limit, _)| limit)
    }

    pub fn certificate(self) -> Option<(T, Provenance)> {
        match self {
            Self::Exact { value, source }
            | Self::Upper {
                limit: value,
                source,
            } => Some((value, source)),
            Self::Capped {
                limit,
                limit_source,
                ..
            } => Some((limit, limit_source)),
            Self::Point { .. } | Self::Sketch { .. } => None,
        }
    }
}

impl<T: Copy + Ord> Estimate<T> {
    pub fn restricted_to(self, limit: T, source: Provenance) -> Self {
        let (point, point_source) = match self {
            Self::Upper {
                limit: old,
                source: old_source,
            }
            | Self::Exact {
                value: old,
                source: old_source,
            } => {
                return if old < limit {
                    Self::Upper {
                        limit: old,
                        source: old_source,
                    }
                } else {
                    Self::Upper { limit, source }
                };
            }
            Self::Capped { limit: old, .. } if old <= limit => return self,
            Self::Capped {
                point,
                point_source,
                ..
            } => (point, point_source),
            Self::Point { value, source }
            | Self::Sketch {
                point: value,
                source,
                ..
            } => (value, source),
        };
        Self::Capped {
            point: point.min(limit),
            point_source,
            limit,
            limit_source: source,
        }
    }
}

impl<T: fmt::Display> fmt::Display for Estimate<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exact { value, source } => write!(f, "exact({source}):point={value}"),
            Self::Point { value, source } => write!(f, "stats({source}):point={value}"),
            Self::Upper { limit, source } => write!(f, "bound({source}):hi={limit}"),
            Self::Capped {
                point,
                limit,
                point_source,
                limit_source,
            } => write!(
                f,
                "derived:point={point}({point_source}):hi={limit}({limit_source})"
            ),
            Self::Sketch {
                point,
                interval,
                source,
            } => {
                write!(f, "sketch({source}):point={point}")?;
                if let Some((lo, hi)) = interval {
                    write!(f, ":lo={lo}:hi={hi}")?;
                }
                Ok(())
            }
        }
    }
}
