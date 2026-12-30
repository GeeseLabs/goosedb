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

//! Distribution algebra shared by memo search and stage layout verification.

use std::fmt;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::properties::LogicalProperties;

use crate::planner::properties::DistributionReq;
use crate::planner::properties::PropKey;
use crate::planner::properties::expand_equiv_class;
use crate::planner::properties::hash_types_compatible;
use crate::planner::properties::keys_equivalent;

/// Bottom-up delivered data distribution.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Distribution<K> {
    Any,
    Single,
    RoundRobin(usize),
    /// Each key position holds a non-empty class of value-equivalent keys.
    Hash {
        keys: Vec<Vec<K>>,
        workers: usize,
    },
    Broadcast,
}

/// Search can use equivalences, constants and functional dependencies.
pub type DeliveredDist = Distribution<PropKey>;
/// A committed exchange must prove the owner of a row with typed expressions.
pub type PhysicalLayout = Distribution<(Expr, DataType)>;

impl<K: PartialEq> Distribution<K> {
    /// Hash positions are ordered and may repeat. Co-location allows any
    /// nonempty subset, while an exact request must match position by position.
    pub(crate) fn matches_hash(
        &self,
        required: &[K],
        workers: usize,
        subset: bool,
        equivalent: impl Fn(&K, &K) -> bool,
        determined: impl Fn(&K) -> bool,
    ) -> bool {
        let Self::Hash {
            keys,
            workers: width,
        } = self
        else {
            return false;
        };
        if *width != workers || keys.is_empty() {
            return false;
        }
        if subset {
            keys.iter().all(|class| {
                class
                    .iter()
                    .any(|key| determined(key) || required.iter().any(|r| equivalent(key, r)))
            })
        } else {
            keys.len() == required.len()
                && keys
                    .iter()
                    .zip(required)
                    .all(|(class, r)| class.iter().any(|key| equivalent(key, r)))
        }
    }

    /// Remapping can add or lose aliases. Losing every representative of
    /// even one hash position invalidates the layout of the entire row.
    pub(crate) fn remap(self, mut map: impl FnMut(K, &mut Vec<K>)) -> Self {
        let Self::Hash { keys, workers } = self else {
            return self;
        };
        let mut mapped = Vec::with_capacity(keys.len());
        for class in keys {
            let mut out = Vec::new();
            for key in class {
                map(key, &mut out);
            }
            if out.is_empty() {
                return Self::Any;
            }
            mapped.push(out);
        }
        Self::Hash {
            keys: mapped,
            workers,
        }
    }

    /// UNION retains only hash keys available at the same position in every
    /// branch. Replicas and arbitrary round-robin streams have no shared owner.
    pub(crate) fn common(mut branches: impl Iterator<Item = Self>) -> Self {
        let Some(first) = branches.next() else {
            return Self::Any;
        };
        match first {
            Self::Single if branches.all(|b| b == Self::Single) => Self::Single,
            Self::Hash { mut keys, workers } => {
                for branch in branches {
                    let Self::Hash {
                        keys: other,
                        workers: width,
                    } = branch
                    else {
                        return Self::Any;
                    };
                    if width != workers || other.len() != keys.len() {
                        return Self::Any;
                    }
                    for (class, rhs) in keys.iter_mut().zip(other) {
                        class.retain(|key| rhs.contains(key));
                        if class.is_empty() {
                            return Self::Any;
                        }
                    }
                }
                Self::Hash { keys, workers }
            }
            _ => Self::Any,
        }
    }
}

impl DeliveredDist {
    pub fn from_partitioning(
        partitioning: &Partitioning,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> Self {
        match partitioning {
            Partitioning::Single => Self::Single,
            Partitioning::Broadcast => Self::Broadcast,
            Partitioning::RoundRobin(w) => Self::RoundRobin(*w),
            Partitioning::Hash(exprs, w) => {
                if exprs.is_empty() {
                    Self::Single
                } else {
                    let keys = exprs
                        .iter()
                        .map(|e| expand_equiv_class(PropKey::from_expr(e, schema), schema, lprops))
                        .collect();
                    Self::Hash { keys, workers: *w }
                }
            }
        }
    }

    /// Check whether this delivered distribution satisfies `req` using proven
    /// [`LogicalProperties`] (equivalences, constants, and functional dependencies).
    pub fn satisfies(
        &self,
        req: &DistributionReq,
        workers: usize,
        schema: &Schema,
        lprops: Option<&LogicalProperties>,
    ) -> bool {
        match req {
            DistributionReq::Any => !matches!(self, Self::Broadcast),
            DistributionReq::Single => workers <= 1 || matches!(self, Self::Single),
            DistributionReq::Broadcast => workers <= 1 || matches!(self, Self::Broadcast),
            DistributionReq::HashExact {
                keys,
                workers: width,
            } => {
                *width <= 1
                    || workers <= 1
                    || self.matches_hash(
                        keys,
                        *width,
                        false,
                        |a, b| hash_keys_equivalent(a, b, schema, lprops),
                        |_| false,
                    )
            }
            DistributionReq::HashSubset {
                keys,
                workers: width,
            } => {
                if *width <= 1 || workers <= 1 || matches!(self, Self::Single) {
                    return true;
                }
                if !matches!(self, Self::Hash { workers, .. } if workers == width) {
                    return false;
                }
                let closure = lprops.map(|facts| {
                    let slots: Vec<_> = keys.iter().filter_map(|k| k.to_slot(schema)).collect();
                    facts.fd_closure(&slots)
                });
                self.matches_hash(
                    keys,
                    *width,
                    true,
                    |a, b| hash_keys_equivalent(a, b, schema, lprops),
                    |key| {
                        key.to_slot(schema).is_some_and(|slot| {
                            lprops.is_some_and(|p| p.constants.contains_key(&slot))
                                || closure.as_ref().is_some_and(|c| c.contains(&slot))
                        })
                    },
                )
            }
        }
    }

    pub fn format_with_schema(&self, schema: &Schema) -> String {
        match self {
            Self::Any => "Any".to_owned(),
            Self::Single => "Single".to_owned(),
            Self::Broadcast => "Broadcast".to_owned(),
            Self::RoundRobin(w) => format!("RoundRobin({w}w)"),
            Self::Hash { keys, workers } => {
                let parts = keys
                    .iter()
                    .map(|class| {
                        if class.len() <= 1 {
                            class
                                .first()
                                .map_or_else(String::new, |k| k.format_with_schema(schema))
                        } else {
                            format!(
                                "{{{}}}",
                                class
                                    .iter()
                                    .map(|k| k.format_with_schema(schema))
                                    .collect::<Vec<_>>()
                                    .join("=")
                            )
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("Hash({parts}; {workers}w)")
            }
        }
    }
}

impl fmt::Display for DeliveredDist {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Any => f.write_str("Any"),
            Self::Single => f.write_str("Single"),
            Self::Broadcast => f.write_str("Broadcast"),
            Self::RoundRobin(w) => write!(f, "RoundRobin({w}w)"),
            Self::Hash { keys, workers } => {
                f.write_str("Hash(")?;
                for (i, class) in keys.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    if class.len() <= 1 {
                        if let Some(k) = class.first() {
                            write!(f, "{k}")?;
                        }
                    } else {
                        f.write_str("{")?;
                        for (j, k) in class.iter().enumerate() {
                            if j > 0 {
                                f.write_str("=")?;
                            }
                            write!(f, "{k}")?;
                        }
                        f.write_str("}")?;
                    }
                }
                write!(f, "; {workers}w)")
            }
        }
    }
}

fn hash_keys_equivalent(
    a: &PropKey,
    b: &PropKey,
    schema: &Schema,
    lprops: Option<&LogicalProperties>,
) -> bool {
    if !keys_equivalent(a, b, schema, lprops) {
        return false;
    }
    match (a.data_type(schema), b.data_type(schema)) {
        (Some(ta), Some(tb)) => hash_types_compatible(&ta, &tb),
        _ => a == b,
    }
}
