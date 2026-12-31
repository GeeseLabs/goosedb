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

//! Grouping strategy gating tests.

#[path = "grouping_tests/deferred_keys.rs"]
mod deferred_keys;
#[path = "grouping_tests/standard.rs"]
mod standard;

use std::sync::Arc;

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::operators::hash_join::HashJoinTable;

fn build_sparse_int64_join(
    build_schema: Schema,
    keys: &[i64],
    payload_col: Vector,
) -> Arc<HashJoinTable> {
    let key_vec = Vector::from_scalars(
        &DataType::Int64,
        &keys
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let build_schema = if build_schema.fields.iter().all(|f| f.column_id().is_bound()) {
        build_schema
    } else {
        build_schema.with_global_ids()
    };
    let key_expr = goose_ir::col_ref(build_schema.field(0));
    let batch = RowVector::new_with_rows(
        Arc::new(build_schema.clone()),
        vec![key_vec, payload_col],
        keys.len(),
    )
    .unwrap();
    let fast_paths = goose_exec::FastPathSwitches::default();
    let table = HashJoinTable::build_with_spec(
        vec![batch],
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::new(build_schema),
            build_key_exprs: &[key_expr],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_join(),
            drivers: 1,
            memory_pool: None,
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    // Sparse Int64 keys force Storage::DomainU64 { layout: NarrowDomain::SingleInt }.
    assert_eq!(table.single_integer_key_col(), Some((0, DataType::Int64)));
    assert!(!table.unique_single_int_checked());
    Arc::new(table)
}
