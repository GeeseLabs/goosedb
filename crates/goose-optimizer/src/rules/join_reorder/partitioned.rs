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

//! Bounded physical-property estimates for distributed inner-join enumeration.
//! These estimates select an equivalent logical tree; execution still proves
//! both input distributions and inserts exchanges in the physical planner.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::LogicalPlan;

use crate::rules::join_reorder::EquiEdge;
use crate::rules::join_reorder::ExchangeStrategy;
use crate::rules::join_reorder::JoinCostModel;
use crate::rules::join_reorder::JoinReorder;
use crate::rules::join_reorder::JoinTree;
use crate::rules::join_reorder::connected_splits;

// At most 32 edges, each contributing at most two distinct column slots.
pub type HashKeys = u64;

/// Maximum composite hash-key width tracked per DP witness. Joins with more
/// keys still price repartition/broadcast accurately and degrade their output
/// layout to unpartitioned (`HashLayout::ANY`) if neither input already aligns.
const MAX_HASH_COMPONENTS: usize = 4;

/// Ordered sequence of key equivalence classes matching physical
/// `Distribution::Hash(classes, workers)`.
///
/// Invariants:
/// - `len as usize <= MAX_HASH_COMPONENTS`
/// - `classes[..len]` are non-zero bitmasks
/// - `classes[len..]` are `0` so derived `Eq`/`Ord` are canonical
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Debug)]
pub struct HashLayout {
    len: u8,
    classes: [HashKeys; MAX_HASH_COMPONENTS],
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Positions {
    len: u8,
    indices: [u8; MAX_HASH_COMPONENTS],
}

impl HashLayout {
    pub const ANY: Self = Self {
        len: 0,
        classes: [0; MAX_HASH_COMPONENTS],
    };

    #[cfg(feature = "test-utils")]
    pub fn single(mask: HashKeys) -> Self {
        Self::from_classes(&[mask])
    }

    pub fn from_classes(classes: &[HashKeys]) -> Self {
        if classes.is_empty() || classes.len() > MAX_HASH_COMPONENTS || classes.contains(&0) {
            return Self::ANY;
        }
        let mut out = [0; MAX_HASH_COMPONENTS];
        out[..classes.len()].copy_from_slice(classes);
        Self {
            len: classes.len() as u8,
            classes: out,
        }
    }

    pub fn mask(self) -> HashKeys {
        self.classes[..self.len as usize]
            .iter()
            .fold(0, |acc, &c| acc | c)
    }

    /// True iff every ordered component class of `self` matches some component
    /// class in `target`, mirroring physical `Distribution::positions` subset
    /// alignment against a parent join's required keys.
    pub fn satisfies_target(self, target: Self) -> bool {
        if self.len == 0 || target.len == 0 {
            return false;
        }
        let target_slice = &target.classes[..target.len as usize];
        self.classes[..self.len as usize]
            .iter()
            .all(|&class| target_slice.iter().any(|&req| class & req != 0))
    }

    /// Retain only slots referenced by edges leaving the current subset.
    /// Mirrors physical `remap`: dropping any composite component invalidates
    /// the entire hash layout.
    pub fn project(self, future: HashKeys) -> Self {
        if self.len == 0 {
            return Self::ANY;
        }
        let mut out = [0; MAX_HASH_COMPONENTS];
        for (dst, &class) in out.iter_mut().zip(&self.classes[..self.len as usize]) {
            let kept = class & future;
            if kept == 0 {
                return Self::ANY;
            }
            *dst = kept;
        }
        Self {
            len: self.len,
            classes: out,
        }
    }

    /// Locate each ordered hash component in `crossing`, mirroring physical
    /// `Distribution::positions`.
    fn positions(self, crossing: &[(HashKeys, HashKeys)], on_left: bool) -> Option<Positions> {
        if self.len == 0 || crossing.is_empty() {
            return None;
        }
        let mut indices = [0u8; MAX_HASH_COMPONENTS];
        for (dst, &class) in indices.iter_mut().zip(&self.classes[..self.len as usize]) {
            let pos = crossing.iter().position(|&(lk, rk)| {
                let side = if on_left { lk } else { rk };
                class & side != 0
            })?;
            *dst = pos as u8;
        }
        Some(Positions {
            len: self.len,
            indices,
        })
    }

    /// Propagate a preserved probe hash layout across inner-join equalities,
    /// mirroring physical `distribution_from_children` for `HashJoin(Inner)`.
    pub fn expand(self, crossing: &[(HashKeys, HashKeys)], from_left: bool) -> Self {
        if self.len == 0 {
            return Self::ANY;
        }
        let mut out = self.classes;
        for class in &mut out[..self.len as usize] {
            for &(lk, rk) in crossing {
                if from_left {
                    if *class & lk != 0 {
                        *class |= rk;
                    }
                } else if *class & rk != 0 {
                    *class |= lk;
                }
            }
        }
        Self {
            len: self.len,
            classes: out,
        }
    }
}

#[derive(Clone, Copy)]
struct Witness {
    hash: HashLayout,
    traffic: f64,
    left_set: usize,
    left_variant: usize,
    right_variant: usize,
}

impl Witness {
    const EMPTY: Self = Self {
        hash: HashLayout::ANY,
        traffic: f64::INFINITY,
        left_set: 0,
        left_variant: 0,
        right_variant: 0,
    };
}

fn retain<const N: usize>(front: &mut [Witness; N], candidate: Witness, local: bool) {
    if !candidate.traffic.is_finite() {
        return;
    }
    if local {
        let old = &mut front[0];
        if candidate.traffic < old.traffic
            || (candidate.traffic == old.traffic && candidate.left_set < old.left_set)
        {
            *old = candidate;
        }
        return;
    }
    if let Some(i) = front
        .iter()
        .position(|w| w.traffic.is_finite() && w.hash == candidate.hash)
    {
        if candidate.traffic >= front[i].traffic {
            return;
        }
        front[i..].rotate_left(1);
        front[N - 1] = Witness::EMPTY;
    }
    // Subset witnesses are referenced by index only after its frontier is complete.
    if let Some(i) = front.iter().position(|w| {
        candidate
            .traffic
            .total_cmp(&w.traffic)
            .then(candidate.hash.cmp(&w.hash))
            .then(candidate.left_set.cmp(&w.left_set))
            .is_lt()
    }) {
        front[i..].rotate_right(1);
        front[i] = candidate;
    }
}

fn expand_class(mut class: HashKeys, crossing: &[(HashKeys, HashKeys)]) -> HashKeys {
    loop {
        let before = class;
        for &(lm, rm) in crossing {
            if class & lm != 0 {
                class |= rm;
            }
            if class & rm != 0 {
                class |= lm;
            }
        }
        if class == before {
            break;
        }
    }
    class
}

/// Estimate which input layout survives the pairwise physical join choice and
/// its exchange cost under the shared `goose_ir::stats` contract. Actual worker
/// routing is never inferred from this estimate.
pub fn estimated_delivery(
    left: HashLayout,
    right: HashLayout,
    crossing: &[(HashKeys, HashKeys)],
    left_bytes: u64,
    right_bytes: u64,
    network: JoinReorder,
) -> (HashLayout, u64) {
    let l_pos = left.positions(crossing, true);
    let r_pos = right.positions(crossing, false);
    // Mirror physical `JoinAlignment::from_layouts`: when both inputs satisfy
    // different ordered key subsets, retain the larger side.
    let chosen = if left_bytes >= right_bytes {
        l_pos.or(r_pos)
    } else {
        r_pos.or(l_pos)
    };
    let left_aligned = chosen.is_some() && l_pos == chosen;
    let right_aligned = chosen.is_some() && r_pos == chosen;
    // Inner-join equality makes both names usable only after this join.
    let delivered = if let Some(idx) = chosen {
        let mut classes = [0; MAX_HASH_COMPONENTS];
        for (j, dst) in classes.iter_mut().take(idx.len as usize).enumerate() {
            let (lk, rk) = crossing[idx.indices[j] as usize];
            let mut class = lk | rk;
            if left_aligned {
                class |= left.classes[j];
            }
            if right_aligned {
                class |= right.classes[j];
            }
            *dst = expand_class(class, crossing);
        }
        HashLayout {
            len: idx.len,
            classes,
        }
    } else if !crossing.is_empty() && crossing.len() <= MAX_HASH_COMPONENTS {
        let mut classes = [0; MAX_HASH_COMPONENTS];
        for (j, &(lk, rk)) in crossing.iter().enumerate() {
            classes[j] = expand_class(lk | rk, crossing);
        }
        HashLayout {
            len: crossing.len() as u8,
            classes,
        }
    } else {
        HashLayout::ANY
    };
    let (strategy, cost) = network.choose_exchange(
        left_bytes,
        right_bytes,
        left_aligned,
        right_aligned,
        true,
        true,
    );
    match strategy {
        ExchangeStrategy::BroadcastRight => (left.expand(crossing, true), cost),
        ExchangeStrategy::BroadcastLeft => (right.expand(crossing, false), cost),
        ExchangeStrategy::Repartition => (delivered, cost),
    }
}

fn recover<const N: usize>(set: usize, variant: usize, subsets: &[[Witness; N]]) -> JoinTree {
    if set.is_power_of_two() {
        return JoinTree::Leaf(set.trailing_zeros() as usize);
    }
    let w = subsets[set][variant];
    JoinTree::join(
        recover(w.left_set, w.left_variant, subsets),
        recover(set ^ w.left_set, w.right_variant, subsets),
    )
}

type KeyPair = ((usize, HashKeys), (usize, HashKeys));

pub struct Layout {
    keys: Vec<KeyPair>,
    edge_masks: Vec<usize>,
    leaf_layouts: Vec<HashLayout>,
    root_target: Option<HashLayout>,
    pub bytes: Vec<u64>,
    pub widths: Vec<usize>,
    pool: JoinReorder,
}

impl Layout {
    #[cfg(feature = "test-utils")]
    pub fn new(
        leaves: &[LogicalPlan],
        edges: &[EquiEdge],
        rows: &[f64],
        pool: JoinReorder,
    ) -> Option<Self> {
        Self::new_with_hints(leaves, edges, rows, pool, &[], None)
    }

    pub fn new_with_hints(
        leaves: &[LogicalPlan],
        edges: &[EquiEdge],
        rows: &[f64],
        pool: JoinReorder,
        leaf_hints: &[Option<Vec<usize>>],
        root_target: Option<&[(usize, usize)]>,
    ) -> Option<Self> {
        // Bound crossing-edge work as well as subset count and witnesses per subset.
        if edges.len() > 32 {
            return None;
        }
        let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
        // A coercion can rehash a key; do not assign it the source slot's distribution.
        let slots: Vec<_> = edges
            .iter()
            .map(|e| {
                let ls = &schemas[e.left_leaf];
                let rs = &schemas[e.right_leaf];
                let a = goose_ir::properties::column_slot(&e.left_expr, ls)?;
                let b = goose_ir::properties::column_slot(&e.right_expr, rs)?;
                (ls.field(a).data_type == rs.field(b).data_type)
                    .then_some(((e.left_leaf, a), (e.right_leaf, b)))
            })
            .collect::<Option<_>>()?;
        let mut edge_slots = HashSet::new();
        let mut has_reused_slot = false;
        for &(a, b) in &slots {
            if !edge_slots.insert(a) {
                has_reused_slot = true;
            }
            if !edge_slots.insert(b) {
                has_reused_slot = true;
            }
        }
        let target_slots: HashSet<(usize, usize)> =
            root_target.into_iter().flatten().copied().collect();
        let has_leaf_alignment = leaf_hints.iter().enumerate().any(|(leaf, hint)| {
            hint.as_ref().is_some_and(|cols| {
                !cols.is_empty()
                    && cols.len() <= MAX_HASH_COMPONENTS
                    && cols.iter().all(|&c| {
                        edge_slots.contains(&(leaf, c)) || target_slots.contains(&(leaf, c))
                    })
            })
        });
        let has_target_alignment = root_target.is_some_and(|target| {
            !target.is_empty()
                && target.len() <= MAX_HASH_COMPONENTS
                && target.iter().any(|slot| edge_slots.contains(slot))
        });
        // A hash layout can save an exchange only when a slot repeats across edges,
        // a leaf enters already partitioned on a join/target key, or an enclosing
        // parent join requests a key produced inside this component.
        if !(has_reused_slot || has_leaf_alignment || has_target_alignment) {
            return None;
        }
        let mut indices = HashMap::new();
        let mut bit = |slot| -> Option<HashKeys> {
            if let Some(&idx) = indices.get(&slot) {
                return Some(1u64 << idx);
            }
            let next = indices.len();
            if next >= 64 {
                return None;
            }
            indices.insert(slot, next);
            Some(1u64 << next)
        };
        let keys: Vec<_> = slots
            .iter()
            .map(|&(a, b)| Some(((a.0, bit(a)?), (b.0, bit(b)?))))
            .collect::<Option<_>>()?;
        let edge_masks: Vec<_> = slots
            .iter()
            .map(|&(a, b)| (1usize << a.0) | (1usize << b.0))
            .collect();
        let root_target = root_target
            .filter(|t| !t.is_empty() && t.len() <= MAX_HASH_COMPONENTS)
            .and_then(|target| {
                let bits: Vec<HashKeys> = target
                    .iter()
                    .map(|&slot| bit(slot))
                    .collect::<Option<_>>()?;
                Some(HashLayout::from_classes(&bits))
            })
            .filter(|layout| layout.len > 0);
        let mut leaf_layouts = vec![HashLayout::ANY; leaves.len()];
        for (leaf, hint) in leaf_hints.iter().enumerate().take(leaves.len()) {
            if let Some(cols) = hint
                && !cols.is_empty()
                && cols.len() <= MAX_HASH_COMPONENTS
                && let Some(bits) = cols
                    .iter()
                    .map(|&c| indices.get(&(leaf, c)).map(|&idx| 1u64 << idx))
                    .collect::<Option<Vec<_>>>()
            {
                leaf_layouts[leaf] = HashLayout::from_classes(&bits);
            }
        }
        let mut widths = vec![0usize; rows.len()];
        let mut bytes = vec![0u64; rows.len()];
        for set in 1..rows.len() {
            let leaf = set.trailing_zeros() as usize;
            widths[set] = widths[set & (set - 1)].saturating_add(schemas[leaf].nominal_row_bytes());
            bytes[set] = goose_ir::stats::estimated_bytes(rows[set], widths[set]);
        }
        Some(Self {
            keys,
            edge_masks,
            leaf_layouts,
            root_target,
            bytes,
            widths,
            pool,
        })
    }

    /// Build a distributed exchange layout over contracted IDP super-nodes so the final
    /// exact-DP contraction step runs through [`search`] without a separate DP table.
    pub(crate) fn for_super_nodes(
        leaves: &[LogicalPlan],
        active_orig_masks: &[u64],
        edges: &[EquiEdge],
        rows: &[f64],
        widths: Vec<usize>,
        pool: JoinReorder,
    ) -> Self {
        let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema_ref).collect();
        let mut keys = Vec::new();
        let mut edge_masks = Vec::new();
        let mut indices = HashMap::new();
        let mut can_track_keys = true;
        for e in edges {
            let Some(a) = active_orig_masks
                .iter()
                .position(|&m| m & (1u64 << e.left_leaf) != 0)
            else {
                continue;
            };
            let Some(b) = active_orig_masks
                .iter()
                .position(|&m| m & (1u64 << e.right_leaf) != 0)
            else {
                continue;
            };
            if a == b {
                continue;
            }
            if keys.len() >= 32 {
                can_track_keys = false;
                break;
            }
            let ls = &schemas[e.left_leaf];
            let rs = &schemas[e.right_leaf];
            let Some(sa) = goose_ir::properties::column_slot(&e.left_expr, ls) else {
                continue;
            };
            let Some(sb) = goose_ir::properties::column_slot(&e.right_expr, rs) else {
                continue;
            };
            if ls.field(sa).data_type != rs.field(sb).data_type {
                continue;
            }
            let mut bit = |slot: (usize, usize)| -> Option<HashKeys> {
                if let Some(&idx) = indices.get(&slot) {
                    return Some(1u64 << idx);
                }
                let next = indices.len();
                if next >= 64 {
                    return None;
                }
                indices.insert(slot, next);
                Some(1u64 << next)
            };
            let (Some(bit_a), Some(bit_b)) = (bit((e.left_leaf, sa)), bit((e.right_leaf, sb)))
            else {
                can_track_keys = false;
                break;
            };
            keys.push(((a, bit_a), (b, bit_b)));
            edge_masks.push((1usize << a) | (1usize << b));
        }
        if !can_track_keys {
            keys.clear();
            edge_masks.clear();
        }
        let mut bytes = vec![0u64; rows.len()];
        for set in 1..rows.len() {
            bytes[set] = goose_ir::stats::estimated_bytes(rows[set], widths[set]);
        }
        Self {
            keys,
            edge_masks,
            leaf_layouts: vec![HashLayout::ANY; active_orig_masks.len()],
            root_target: None,
            bytes,
            widths,
            pool,
        }
    }
}

/// Computes cumulative nominal row byte widths for every leaf subset bitmask.
pub(crate) fn subset_widths(leaves: &[LogicalPlan]) -> Vec<usize> {
    let mut widths = vec![0usize; 1usize << leaves.len()];
    for set in 1..widths.len() {
        let leaf = set.trailing_zeros() as usize;
        widths[set] =
            widths[set & (set - 1)].saturating_add(leaves[leaf].schema_ref().nominal_row_bytes());
    }
    widths
}

/// The same connected-subset search uses one cost witness on a single worker
/// and bounded hash-delivery alternatives when all equivalent bases can price traffic.
pub fn search<const N: usize>(
    neighbors: &[usize],
    rows: &[f64],
    widths: Option<&[usize]>,
    layout: Option<&Layout>,
) -> Option<(JoinTree, f64)> {
    let model = JoinCostModel::default();
    let keys = layout.map_or(&[][..], |layout| &layout.keys);
    let edge_masks = layout.map_or(&[][..], |layout| &layout.edge_masks);
    let widths = widths.or_else(|| layout.map(|l| l.widths.as_slice()));
    let root_target = layout.and_then(|layout| layout.root_target);
    let root_target_mask = root_target.map_or(0, HashLayout::mask);
    let full_set = rows.len() - 1;
    let mut front = vec![[Witness::EMPTY; N]; rows.len()];
    for set in 1..rows.len() {
        let inside = |leaf| set & (1usize << leaf) != 0;
        let mut future = keys
            .iter()
            .filter_map(|&(a, b)| match (inside(a.0), inside(b.0)) {
                (true, false) => Some(a.1),
                (false, true) => Some(b.1),
                _ => None,
            })
            .fold(0, |mask, bit| mask | bit);
        future |= root_target_mask;
        if set.is_power_of_two() {
            let leaf = set.trailing_zeros() as usize;
            front[set][0].hash =
                layout.map_or(HashLayout::ANY, |l| l.leaf_layouts[leaf].project(future));
            front[set][0].traffic = 0.;
            continue;
        }
        let mut winners = [Witness::EMPTY; N];
        for (left, right) in connected_splits(set, neighbors) {
            if front[left][0].traffic.is_finite() && front[right][0].traffic.is_finite() {
                let mut crossing = [(0u64, 0u64); 32];
                let mut crossing_len = 0usize;
                for (&(a, b), &mask) in keys.iter().zip(edge_masks) {
                    if set & mask != mask {
                        continue;
                    }
                    let pair = match (left & (1 << a.0) != 0, left & (1 << b.0) != 0) {
                        (true, false) => Some((a.1, b.1)),
                        (false, true) => Some((b.1, a.1)),
                        _ => None,
                    };
                    if let Some(pair) = pair {
                        crossing[crossing_len] = pair;
                        crossing_len += 1;
                    }
                }
                let crossing = &crossing[..crossing_len];
                let build_width = widths.map_or(0, |w| w[right]);
                let out_width = widths.map_or(0, |w| w[set]);
                let local_work = model.estimate_hash_join_cost(
                    rows[right],
                    build_width,
                    rows[left],
                    rows[set],
                    out_width,
                );
                for (li, l) in front[left]
                    .iter()
                    .take_while(|w| w.traffic.is_finite())
                    .enumerate()
                {
                    for (ri, r) in front[right]
                        .iter()
                        .take_while(|w| w.traffic.is_finite())
                        .enumerate()
                    {
                        let (hash, net) = layout.map_or((HashLayout::ANY, 0), |layout| {
                            estimated_delivery(
                                l.hash,
                                r.hash,
                                crossing,
                                layout.bytes[left],
                                layout.bytes[right],
                                layout.pool,
                            )
                        });
                        let exit_bytes = if set == full_set {
                            match (layout, root_target) {
                                (Some(layout), Some(target)) if !hash.satisfies_target(target) => {
                                    goose_ir::stats::repartition_exchange_cost(
                                        layout.bytes[set],
                                        layout.pool.broadcast_threshold,
                                        layout.pool.workers,
                                    )
                                }
                                _ => 0,
                            }
                        } else {
                            0
                        };
                        let net_work = model.exchange_work(net.saturating_add(exit_bytes));
                        retain(
                            &mut winners,
                            Witness {
                                hash: hash.project(future),
                                traffic: l.traffic + r.traffic + local_work + net_work,
                                left_set: left,
                                left_variant: li,
                                right_variant: ri,
                            },
                            layout.is_none(),
                        );
                    }
                }
            }
        }
        front[set] = winners;
    }
    let best = front.last()?.first().filter(|w| w.traffic.is_finite())?;
    Some((recover(rows.len() - 1, 0, &front), best.traffic))
}
