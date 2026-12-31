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

//! Command line entry points for SQL, coordination, and workers.

mod cli;
mod client;
mod completions;
mod config;
mod copy;
mod dataset;
mod diagnostic;
mod diff;
mod drilldown;
mod error;
mod execution_log;
mod flock;
mod inspect;
mod internal_sql;
mod job;
mod job_ref;
mod local_scan;
mod mcp;
mod output;
mod platform;
mod profile;
mod repl;
mod serve;
mod sql;
mod stdin_sniff;
mod tui;
mod ui;
mod worker;
mod workspace;
mod workspace_tools;

mod entry;
pub use entry::main;
pub use entry::main_with_udfs;

/// Integration test utilities.
#[cfg(feature = "test-utils")]
pub mod test_utils;
