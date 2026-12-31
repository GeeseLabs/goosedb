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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_test_kit::fixtures::batches_to_rows;

#[test]
fn hash_join_limit_stops_duplicate_matches_before_the_next_chunk() {
    let side = |name: &str, keys: &[i64]| {
        let schema =
            Schema::from_fields([Field::new(name, DataType::Int64, false)]).with_global_ids();
        let key = col_ref(schema.field(0));
        let rows = keys.iter().map(|&k| vec![Int64(k)]).collect();
        (Box::new(PhysicalPlan::Values { schema, rows }), key)
    };
    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(2);
    let catalog = Default::default();

    // One probe batch. OFFSET consumes the first of three chunks for key 1.
    // Key 0 reaches the residual only when LIMIT requests a fourth chunk.
    for (residual, fetch, expected_chunks) in [
        (false, 1, Some(2)),
        (false, 5, Some(4)),
        (true, 4, Some(3)),
        (true, 5, None),
    ] {
        let (left, a) = side("a", &[1, 0]);
        let (right, b) = side("b", &[1, 1, 1, 1, 1, 1, 0, 0]);
        let join = PhysicalPlan::HashJoin {
            schema: left.schema().merge(&right.schema()),
            left,
            right,
            build_side: Default::default(),
            join_type: JoinType::Inner,
            filter: residual
                .then(|| binary(lit(1_i64), BinaryOp::IntDiv, a.clone()).gt(lit(0_i64))),
            on: vec![(a, b)],
            null_equals_null: vec![false],
            output_projection: None,
        };
        let plan = PhysicalPlan::Limit {
            input: Box::new(join),
            skip: 2,
            fetch: Some(fetch),
        };
        let pool = MemoryPool::new(1 << 20);
        let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
        let result = execute_physical_plan(&plan, &ctx);
        if let Some(chunks) = expected_chunks {
            let (out, profile) = result.unwrap();
            let expected = [1, 1, 1, 1, 0]
                .into_iter()
                .take(fetch)
                .map(|k| vec![Int64(k); 2])
                .collect::<Vec<_>>();
            assert_eq!(batches_to_rows(&out), expected);
            let limit = profile.root.unwrap();
            assert_eq!(limit.kind, ProfileOperatorKind::Limit);
            let join = &limit.children[0];
            assert_eq!(join.kind, ProfileOperatorKind::HashJoin);
            assert!(!join.rf_meta.elided_exact_rf);
            assert_eq!(join.metrics.batches_in, 1);
            assert_eq!(join.metrics.batches_out, chunks);
            assert_eq!(join.metrics.rows_out, 2 * chunks);
        } else {
            assert_eq!(result.unwrap_err().code, ErrorCode::DivisionByZero);
        }
        assert!(pool.peak_bytes() > 0);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
