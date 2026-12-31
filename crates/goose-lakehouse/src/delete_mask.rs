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

//! Adapter bridging `roaring::RoaringTreemap` to [`goose_io::RowDeleteMask`].

use std::sync::Arc;

use roaring::RoaringTreemap;

#[derive(Debug, Clone)]
pub struct RoaringDeleteMask(pub Arc<RoaringTreemap>);

impl RoaringDeleteMask {
    pub fn from_arc(bitmap: Arc<RoaringTreemap>) -> Arc<dyn goose_io::RowDeleteMask> {
        Arc::new(Self(bitmap))
    }

    pub fn new(bitmap: RoaringTreemap) -> Self {
        Self(Arc::new(bitmap))
    }
}

impl goose_io::RowDeleteMask for RoaringDeleteMask {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn contains(&self, row: u64) -> bool {
        self.0.contains(row)
    }

    fn range_cardinality(&self, start: u64, end_exclusive: u64) -> u64 {
        self.0.range_cardinality(start..end_exclusive)
    }

    fn range_cardinality_from(&self, start: u64) -> u64 {
        self.0.range_cardinality(start..=u64::MAX)
    }
}
