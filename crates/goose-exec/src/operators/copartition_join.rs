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

//! Co-partitioned hash join over two radix-partitioned `HashAgg(Single)` inputs sharing
//! the exact same join keys and hash function.
//!
//! Each partition `p in 0..P` finalizes its local `right` and `left` `AggHashTable`s in
//! L2/L3-sized working memory, probes `left` groups directly against `right`'s already-built
//! hash table using precomputed hashes (and packed key words when layouts match), streams
//! joined batches directly into the downstream pipeline, and drops both partition tables
//! before moving to the next partition.

mod emit;
mod prepare;

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::Schema;
use parking_lot::Mutex;

pub(crate) use self::prepare::prepare_copartitioned_join;
use super::hash_agg::exec::HashAggExec;
use super::hash_agg::packed;
use super::hash_agg::shared::PartitionPiece;
use super::hash_agg::table::AggHashTable;
use super::hash_agg::table::GroupKeyStore;
use super::hash_agg::table::I64KeyStore;
use super::hash_agg::table::RowKeyStore;
use super::hash_agg::table::Utf8KeyStore;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;

pub(crate) struct CoPartitionedJoinSpec {
    pub(crate) join_type: JoinType,
    pub(crate) null_equals_null: Vec<bool>,
    pub(crate) output_schema: Arc<Schema>,
    /// Output column indices read from `left_exec` output (`0..num_keys` keys, `num_keys..` aggs).
    pub(crate) left_out_cols: Vec<usize>,
    /// Output column indices read from `right_exec` output (`0..num_keys` keys, `num_keys..`
    /// aggs).
    pub(crate) right_out_cols: Vec<usize>,
    pub(crate) left_exec: Arc<HashAggExec>,
    pub(crate) right_exec: Arc<HashAggExec>,
    pub(crate) join_metrics: Arc<OperatorMetrics>,
}

pub(super) struct SidePartition<K: GroupKeyStore> {
    pub(super) locals: Vec<AggHashTable<K>>,
    pub(super) stages: Vec<PartitionPiece>,
}

impl<K: GroupKeyStore> SidePartition<K> {
    fn is_empty(&self) -> bool {
        self.locals.is_empty() && self.stages.is_empty()
    }
}

type PartitionSlot<K> = Mutex<Option<(SidePartition<K>, SidePartition<K>)>>;

pub(super) enum PreparedKind {
    I64 {
        dt: DataType,
        parts: Vec<PartitionSlot<I64KeyStore>>,
    },
    Utf8 {
        parts: Vec<PartitionSlot<Utf8KeyStore>>,
    },
    Row {
        types: Vec<DataType>,
        static_layout: Option<packed::Layout>,
        parts: Vec<PartitionSlot<RowKeyStore>>,
    },
}

pub(crate) struct CoPartitionedJoinTables {
    pub(super) spec: CoPartitionedJoinSpec,
    pub(super) kind: PreparedKind,
    pub(super) num_partitions: usize,
    pub(super) left_p1_unique_ratio: f64,
    pub(super) right_p1_unique_ratio: f64,
    pub(super) _left_reservations: Vec<MemoryReservation>,
    pub(super) _right_reservations: Vec<MemoryReservation>,
    pub(super) _split_charge: MemoryReservation,
}
