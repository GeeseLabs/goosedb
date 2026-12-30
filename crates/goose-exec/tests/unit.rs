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

mod unit {
    mod clear_job_and_keepalive;
    mod config;
    mod expr_compile;
    mod expr_eval;
    mod flow;
    mod key_pack;
    mod memory_pool;
    mod metrics;
    mod morsel;
    mod open_addr;
    mod operators;
    mod pool;
    mod pool_sim;
    mod spill_arbiter;
    mod spill_buffer;
}

#[path = "unit/distributed/mod.rs"]
mod distributed;

#[path = "unit/engine/mod.rs"]
mod engine;

#[path = "unit/planner/mod.rs"]
mod planner;

#[path = "unit/layout_gen.rs"]
mod layout_gen;
use goose_exec::test_utils::operators;
use goose_exec::test_utils::spill_buffer;
