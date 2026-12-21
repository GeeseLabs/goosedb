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

use std::sync::Arc;

pub use goose_parquet::pruning::bloom::BloomProbeState;

#[cfg(feature = "test-utils")]
use super::CachedParquetFile;
use super::page_index::IndexFile;
use crate::IoError;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::parquet_decoder::EarlyPredicate;

/// Whether the on-disk Bloom filters prove that no row of `group` satisfies the
/// conjunction of `predicates`. Called only for groups that survive zone maps,
/// so a filter is fetched for a column only when one of its equality or IN
/// predicates can be tested. Any failure to obtain a filter keeps the group.
#[cfg(feature = "test-utils")]
pub fn excludes(
    file: &CachedParquetFile,
    group: usize,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    store: Option<&Arc<dyn ObjectStore>>,
    coalesce: CoalesceOptions,
    state: &BloomProbeState,
) -> exn::Result<bool, IoError> {
    excludes_leaves(
        &file.into(),
        &file.root_leaf_ranges,
        group,
        predicates,
        store,
        coalesce,
        state,
    )
}

pub(crate) fn excludes_leaves(
    file: &IndexFile<'_>,
    leaves: &[std::ops::Range<usize>],
    group: usize,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    store: Option<&Arc<dyn ObjectStore>>,
    coalesce: CoalesceOptions,
    state: &BloomProbeState,
) -> exn::Result<bool, IoError> {
    let index = goose_parquet::pruning::IndexFile {
        metadata: file.metadata,
        file_schema: file.file_schema,
        file_size: file.file_size,
    };
    goose_parquet::pruning::bloom::excludes(
        &index,
        leaves,
        group,
        predicates,
        |ranges| super::page_index::read_metadata_ranges(file, store, ranges, coalesce),
        state,
    )
}
