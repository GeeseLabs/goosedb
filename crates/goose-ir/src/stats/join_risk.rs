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

use crate::stats::CardinalityEstimate;
use crate::stats::Estimate;
use crate::stats::Provenance;

/// Cost sensitivity to one unmeasured equality domain, independent of the
/// certified maximum number of result rows.
#[derive(Debug, Clone, Copy)]
pub struct JoinEstimate {
    pub assumed_domain: f64,
    uniform_rows: f64,
    pub capped_floor: Estimate<f64>,
    pub risk: f64,
    pub upper: Option<Estimate<u128>>,
}

impl JoinEstimate {
    pub const RISK_SOURCE: &'static str = "risk:unknown-key-multiplicity";

    /// Ratio between the uncertainty-priced row estimate and the uniform join baseline.
    pub fn risk_ratio(&self) -> f64 {
        if self.uniform_rows > 0. {
            (self.risk / self.uniform_rows).max(1.)
        } else {
            1.
        }
    }
}

pub fn input_product(limits: [Option<f64>; 2]) -> Option<Estimate<u128>> {
    // RowEstimate already rounds integer upper bounds outwards. Keep the
    // resulting integer product exact; an unrepresentable certificate is absent.
    let integer = |n: f64| (n >= 0. && n < (u128::MAX as f64)).then(|| n.ceil() as u128);
    let a = integer(limits[0]?)?;
    let b = integer(limits[1]?)?;
    Some(Estimate::Upper {
        limit: a.checked_mul(b)?,
        source: Provenance::InputRowProduct,
    })
}

/// Two inputs with unmeasured equality keys. S is a costing prior for the
/// common domain: the smallest base in the equality class, optionally narrowed
/// by the supplied caps on both distinct counts. It need not bound either input's NDV.
/// Under a uniform prior on D = 1..S and uniform values conditional on D,
/// the expected match rate is sum(1/D)/S = H(S)/S. A certified product of
/// input row limits is an independent upper bound even for skewed data.
pub fn uncertain_join(
    left: CardinalityEstimate,
    right: CardinalityEstimate,
    class_size: f64,
    domains: [Option<Estimate<u64>>; 2],
    limits: [Option<f64>; 2],
) -> Option<JoinEstimate> {
    let measured = domains.map(|value| value.and_then(Estimate::point).map(|n| n.max(1) as f64));
    if measured.iter().all(Option::is_some) {
        return None;
    }
    let cap = domains[0]
        .and_then(Estimate::upper_bound)
        .zip(domains[1].and_then(Estimate::upper_bound))
        .map(|(l, r)| l.max(r));
    let size = cap
        .map_or(class_size, |n| class_size.min(n as f64))
        .round()
        .max(1.);
    // With one measured marginal K, a uniform join uses max(D,K) as its
    // denominator: the first min(K,S) terms have the same match rate.
    // A filter on a near-unique dimension can leave fewer rows than the
    // unfiltered key ceiling. Model containment in the surviving domain when
    // the opposite side supplies a point. The row estimate is only a cost.
    let filtered_domain = [left, right].into_iter().enumerate().find_map(|(i, rows)| {
        let other = measured[1 - i]?;
        let Estimate::Upper { limit, .. } = domains[i]? else {
            return None;
        };
        (rows.est_rows < rows.base_rows && rows.est_rows < limit as f64)
            .then(|| other.max(rows.est_rows).max(1.))
    });
    let match_rate = match (filtered_domain, measured.into_iter().flatten().next()) {
        (Some(ndv), _) => 1. / ndv,
        (_, None) => harmonic(size) / size,
        (_, Some(k)) if k >= size => 1. / k,
        (_, Some(k)) => (1. + harmonic(size) - harmonic(k)) / size,
    };
    let product = left.est_rows * right.est_rows;
    let base_domain = left.base_rows.min(right.base_rows).max(1.);
    let uniform_rows = product / base_domain;
    let capped_domain = cap
        .map_or(base_domain, |n| base_domain.min(n as f64))
        .max(1.);
    let upper = input_product(limits);
    let safe = |rows: f64| upper.map_or(rows, |bound| rows.min(bound.costing_value() as f64));
    let floor = safe(product / capped_domain);
    Some(JoinEstimate {
        assumed_domain: filtered_domain.unwrap_or(size),
        uniform_rows,
        capped_floor: Estimate::Point {
            value: floor,
            source: if capped_domain < base_domain {
                Provenance::KeyDomain
            } else {
                Provenance::UniformJoin
            },
        },
        risk: safe(product * match_rate.min(1.)).max(floor),
        upper,
    })
}

fn harmonic(size: f64) -> f64 {
    // Sum small domains exactly. At S > 32, the next Euler–Maclaurin term
    // 1/(120*S^4) contributes less than 3e-10 to the mean probability.
    if size <= 32. {
        (1..=size as u32).map(|d| 1. / f64::from(d)).sum()
    } else {
        size.ln() + std::f64::consts::EULER_GAMMA + 0.5 / size - 1. / (12. * size.powi(2))
    }
}

/// Price a subset under one uncertain key domain at a time. Without joint
/// statistics, multiplying their uncertainty factors would assume independent
/// fanouts. Take the highest of these alternative scenarios, in output rows.
pub fn price_join_uncertainty(point: f64, alternatives: impl Iterator<Item = JoinEstimate>) -> f64 {
    alternatives.fold(point, |largest, estimate| {
        if estimate.uniform_rows == 0. {
            largest
        } else {
            largest.max(point * (estimate.risk / estimate.uniform_rows))
        }
    })
}
