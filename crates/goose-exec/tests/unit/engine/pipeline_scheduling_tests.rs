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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::memory_pool::MemoryPool;
use goose_exec::test_utils::ext::*;

use super::*;
use crate::engine::RootOutput;
use crate::engine::pull::PhysicalPullSink;
use crate::spill_buffer::SpillableBatchBuffer;

#[test]
fn a_native_single_driver_pull_never_creates_the_worker_pool() {
    let host = goose_ir::GlobalContext::isolated().build();
    let _entered = host.enter();
    let exec = goose_exec::ExecGlobalContext::of(&host);
    let output: RootOutput = Arc::new(|_| Ok(()));
    let sink = PhysicalPullSink::for_output(
        output,
        MemoryPool::new(1 << 20),
        Arc::new(AtomicBool::new(false)),
    );
    let kind = PipelineSinkKind::Pull(&sink);
    let init = |_| {
        Ok(SinkDriverState {
            sink: DriverSink::Collect(SpillableBatchBuffer::new(
                None,
                None,
                OperatorMetrics::new_arc(),
                "Native pull test",
            )),
            scratches: Vec::new(),
            cursor: (),
            blocked: None,
            suspended: None,
            has_open_claim: false,
        })
    };
    let steps = AtomicUsize::new(0);
    let more = |_: &mut SinkDriverState<'_, ()>| Ok(steps.fetch_add(1, Ordering::Relaxed) < 3);
    let sinks = schedule_sink_drivers(&kind, 1, &init, &more).unwrap();
    assert_eq!(sinks.len(), 1);
    assert_eq!(steps.into_inner(), 4);
    assert!(!exec.has_morsel_pool(), "a single native driver ran inline");
}
