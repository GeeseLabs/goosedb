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

//! Lean foundational test utilities with zero engine, planner, or storage dependencies:
//! typed result comparison, pure I/O fault injectors, temporary test directories,
//! deterministic PRNGs, and columnar vector/row builders.

pub mod comparison;
pub mod error;
pub mod fault;
pub mod fixtures;

pub use comparison::Comparison;
pub use comparison::ResultPolicy;
pub use error::TestKitError;
pub use fault::TruncatingReader;
pub use fixtures::TestDir;
