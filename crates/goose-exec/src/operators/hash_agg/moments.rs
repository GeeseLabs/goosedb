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

use goose_ir::AggFunc;
use goose_ir::ScalarValue;

use super::numeric::weighted_product;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;
use crate::error::ExecError;

#[derive(Clone, Copy, Debug)]
struct Origin {
    units: i128,
    scale: i8,
}

impl Origin {
    fn decode(reader: &mut BufReader<'_>) -> exn::Result<Self, ExecError> {
        let scale = reader.u8().map_err(ExecError::from_distributed)? as i8;
        let bytes = reader.take(16).map_err(ExecError::from_distributed)?;
        Ok(Self {
            units: i128::from_le_bytes(bytes.try_into().expect("16-byte origin")),
            scale,
        })
    }

    fn from_value(value: &ScalarValue) -> Option<Self> {
        match value {
            ScalarValue::Decimal128(units, _, scale) => Some(Self {
                units: *units,
                scale: *scale,
            }),
            other => Some(Self {
                units: other.as_integer()?,
                scale: 0,
            }),
        }
    }

    fn as_float(self) -> f64 {
        self.units as f64 / 10_f64.powi(i32::from(self.scale))
    }

    fn difference(self, previous: Self) -> f64 {
        if self.scale == previous.scale {
            // abs_diff handles opposite signs across the full decimal range.
            let magnitude =
                self.units.abs_diff(previous.units) as f64 / 10_f64.powi(i32::from(self.scale));
            if self.units < previous.units {
                -magnitude
            } else {
                magnitude
            }
        } else {
            self.as_float() - previous.as_float()
        }
    }

    fn center(value: &ScalarValue, anchor: &mut Option<Self>, empty: bool) -> Option<f64> {
        let Some(exact) = Self::from_value(value) else {
            return super::scalar_as_f64(value);
        };
        if empty {
            *anchor = Some(exact);
        }
        Some(anchor.map_or_else(|| exact.as_float(), |origin| exact.difference(origin)))
    }

    fn shift(from: Option<Self>, to: Option<Self>) -> f64 {
        match (from, to) {
            (Some(l), Some(r)) => l.difference(r),
            (Some(l), None) => l.as_float(),
            (None, Some(r)) => -r.as_float(),
            (None, None) => 0.0,
        }
    }
}

/// Pébay's parallel update for the third and fourth central sums. The inputs
/// are the two counts and second central sums before either state is updated.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HigherMoments {
    m3: f64,
    m4: f64,
}

impl HigherMoments {
    pub(crate) fn combine(self, other: Self, a: (u64, f64), b: (u64, f64), delta: f64) -> Self {
        let (na, m2a) = a;
        let (nb, m2b) = b;
        let n = (na + nb) as f64;
        let l = na as f64 / n;
        let r = nb as f64 / n;
        let cross = na as f64 * r * delta * delta;
        Self {
            m3: self.m3 + other.m3 + delta * (cross * (l - r) + 3.0 * (l * m2b - r * m2a)),
            m4: self.m4
                + other.m4
                + delta
                    * (4.0 * (l * other.m3 - r * self.m3)
                        + delta
                            * (cross * (l * l - l * r + r * r)
                                + 6.0 * (l * l * m2b + r * r * m2a))),
        }
    }

    pub(crate) fn finish(self, func: AggFunc, count: u64, m2: f64) -> Option<f64> {
        if count == 0 || m2 <= 0.0 {
            return None;
        }
        let n = count as f64;
        let skew = || (self.m3 / n) / (m2 / n).powf(1.5);
        Some(match func {
            AggFunc::SkewnessPop => skew(),
            AggFunc::SkewnessSamp if count >= 3 => (n * (n - 1.0)).sqrt() / (n - 2.0) * skew(),
            AggFunc::KurtosisPop => n * self.m4 / (m2 * m2) - 3.0,
            AggFunc::KurtosisSamp if count >= 4 => {
                let variance = m2 / (n - 1.0);
                let denom = (n - 2.0) * (n - 3.0);
                n * (n + 1.0) / ((n - 1.0) * denom) * (self.m4 / variance.powi(2))
                    - 3.0 * (n - 1.0).powi(2) / denom
            }
            _ => return None,
        })
    }
}

/// Online centered moments with a parallel merge. NULL pairs are skipped by the caller.
#[derive(Clone, Debug, Default)]
pub struct Moments {
    count: u64,
    origin_x: Option<Origin>,
    origin_y: Option<Origin>,
    x: f64,
    y: f64,
    xx: f64,
    yy: f64,
    xy: f64,
    higher: Option<HigherMoments>,
}

impl Moments {
    pub fn new(func: AggFunc) -> Self {
        Self {
            higher: func.uses_higher_moments().then(HigherMoments::default),
            ..Self::default()
        }
    }

    pub fn add_values(&mut self, x: &ScalarValue, y: &ScalarValue) -> bool {
        if x.is_null() || y.is_null() {
            return true;
        }
        let empty = self.count == 0;
        let (Some(x), Some(y)) = (
            Origin::center(x, &mut self.origin_x, empty),
            Origin::center(y, &mut self.origin_y, empty),
        ) else {
            return false;
        };
        self.add(x, y)
    }

    pub(super) fn add_f64_pair(&mut self, x: f64, y: f64) -> bool {
        debug_assert!(self.origin_x.is_none() && self.origin_y.is_none());
        self.add(x, y)
    }

    pub fn add(&mut self, x: f64, y: f64) -> bool {
        let Some(n) = self.count.checked_add(1) else {
            return false;
        };
        let dx = x - self.x;
        if let Some(higher) = &mut self.higher {
            *higher = higher.combine(
                HigherMoments::default(),
                (self.count, self.xx),
                (1, 0.0),
                dx,
            );
        }
        let dy = y - self.y;
        self.x += dx / n as f64;
        self.y += dy / n as f64;
        self.xx += dx * (x - self.x);
        self.yy += dy * (y - self.y);
        self.xy += dx * (y - self.y);
        self.count = n;
        true
    }

    pub fn merge(&mut self, other: &Self) -> bool {
        if other.count == 0 {
            return true;
        }
        if self.count == 0 {
            *self = other.clone();
            return true;
        }
        let Some(n) = self.count.checked_add(other.count) else {
            return false;
        };
        let right = other.count as f64 / n as f64;
        let weight = self.count as f64 * right;
        let dx = Origin::shift(other.origin_x, self.origin_x) + (other.x - self.x);
        let dy = Origin::shift(other.origin_y, self.origin_y) + (other.y - self.y);
        if let (Some(a), Some(b)) = (&mut self.higher, other.higher) {
            *a = a.combine(b, (self.count, self.xx), (other.count, other.xx), dx);
        }
        self.xx += other.xx + weighted_product(dx, dx, weight);
        self.yy += other.yy + weighted_product(dy, dy, weight);
        self.xy += other.xy + weighted_product(dx, dy, weight);
        self.x += dx * right;
        self.y += dy * right;
        self.count = n;
        true
    }

    pub fn encode(&self) -> Vec<u8> {
        let has_origins = self.origin_x.is_some() || self.origin_y.is_some();
        // A univariate state has a count and four doubles, plus an optional exact origin.
        let capacity = match (self.higher.is_some(), has_origins) {
            (true, false) => 40,
            (true, true) => 57,
            (false, false) => 48,
            (false, true) => 85,
        };
        let mut writer = BufWriter {
            buf: Vec::with_capacity(capacity),
        };
        writer.u64(self.count);
        if let Some(higher) = self.higher {
            for value in [self.x, self.xx, higher.m3, higher.m4] {
                writer.f64(value);
            }
            if let Some(origin) = self.origin_x {
                writer.u8(origin.scale as u8);
                writer.buf.extend_from_slice(&origin.units.to_le_bytes());
            }
            return writer.buf;
        }
        for value in [self.x, self.y, self.xx, self.yy, self.xy] {
            writer.f64(value);
        }
        // The 48-byte floating-point layout remains valid. Exact inputs append
        // a tagged pair of optional origins for replay and distributed merges.
        if has_origins {
            writer.u8(1);
            for origin in [self.origin_x, self.origin_y] {
                writer.bool(origin.is_some());
                if let Some(origin) = origin {
                    writer.u8(origin.scale as u8);
                    writer.buf.extend_from_slice(&origin.units.to_le_bytes());
                }
            }
        }
        writer.buf
    }

    pub fn decode_for(func: AggFunc, bytes: &[u8]) -> exn::Result<Self, ExecError> {
        if !func.uses_higher_moments() {
            return Self::decode(bytes);
        }
        if !matches!(bytes.len(), 40 | 57) {
            exn::bail!(ExecError::invalid_sql(
                "Invalid higher moments state length"
            ));
        }
        let mut reader = BufReader::new(bytes);
        let count = reader.u64().map_err(ExecError::from_distributed)?;
        let mut read = || reader.f64().map_err(ExecError::from_distributed);
        let mut state = Self {
            count,
            x: read()?,
            xx: read()?,
            higher: Some(HigherMoments {
                m3: read()?,
                m4: read()?,
            }),
            ..Self::default()
        };
        if reader.remaining() != 0 {
            state.origin_x = Some(Origin::decode(&mut reader)?);
        }
        Ok(state)
    }

    pub fn decode(bytes: &[u8]) -> exn::Result<Self, ExecError> {
        if bytes.len() < 48 {
            exn::bail!(ExecError::invalid_sql("Invalid moments state length"));
        }
        let mut reader = BufReader::new(bytes);
        let count = reader.u64().map_err(ExecError::from_distributed)?;
        let mut read = || reader.f64().map_err(ExecError::from_distributed);
        let mut state = Self {
            count,
            x: read()?,
            y: read()?,
            xx: read()?,
            yy: read()?,
            xy: read()?,
            ..Self::default()
        };
        if reader.remaining() > 0 {
            if reader.u8().map_err(ExecError::from_distributed)? != 1 {
                exn::bail!(ExecError::invalid_sql("Unknown moments state version"));
            }
            for origin in [&mut state.origin_x, &mut state.origin_y] {
                if reader.bool().map_err(ExecError::from_distributed)? {
                    *origin = Some(Origin::decode(&mut reader)?);
                }
            }
            if reader.remaining() != 0 {
                exn::bail!(ExecError::invalid_sql("Invalid moments state length"));
            }
        }
        Ok(state)
    }

    pub fn finish(&self, func: AggFunc) -> Option<f64> {
        let n = self.count;
        if let Some(higher) = self.higher {
            return higher.finish(func, n, self.xx);
        }
        if n == 0 {
            return None;
        }
        let xx = super::numeric::nonnegative_variance(self.xx);
        Some(match func {
            AggFunc::VarPop => xx / n as f64,
            AggFunc::StddevSampCentered if n > 1 => (xx / (n - 1) as f64).sqrt(),
            AggFunc::StddevPop => (xx / n as f64).sqrt(),
            AggFunc::CovarPop => self.xy / n as f64,
            AggFunc::VarSamp if n > 1 => xx / (n - 1) as f64,
            AggFunc::CovarSamp if n > 1 => self.xy / (n - 1) as f64,
            AggFunc::Corr if n > 1 && self.xx > 0.0 && self.yy > 0.0 => {
                let r = self.xy / self.xx.sqrt() / self.yy.sqrt();
                if r.is_finite() { r.clamp(-1.0, 1.0) } else { r }
            }
            _ => return None,
        })
    }
}
