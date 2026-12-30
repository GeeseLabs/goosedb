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

use std::cell::Cell;

use goose_distributed::test_utils::ext::*;
use goose_exec::memory_pool::MemoryPool;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::Vector;

use super::*;

#[test]
fn in_process_hash_exchange_observes_parent_cancel_during_bucket_scan() {
    let config = ExecutionConfig::default();
    let catalog = HashMap::new();
    let parent = AtomicBool::new(false);
    let mut ctx = ExecutionContext::local(&config, &catalog);
    ctx.set_parent_cancelled(&parent);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(64_000, |i| i as i64),
            nulls: None,
        })],
    )
    .unwrap();
    let workers = 256;
    let by = Partitioning::Hash(vec![goose_ir::col("k")], workers);
    let pool = MemoryPool::new(512 << 10);
    let compiled = CompiledPartitioning::new(&by).with_pool(Some(&pool));
    let polls = Cell::new(0);
    let mut inboxes = Vec::new();
    let error = compiled
        .scatter_batch_compiled(
            batch,
            workers,
            &Default::default(),
            0,
            &|| {
                polls.set(polls.get() + 1);
                if polls.get() == 5 {
                    parent.store(true, Ordering::Release);
                }
                ctx.check_cancelled()
            },
            |id, batch| {
                inboxes.push((id, batch));
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(polls.get(), 5);
    assert!(inboxes.is_empty());
    drop(compiled);
    assert_eq!(pool.reserved_bytes(), 0);
}
