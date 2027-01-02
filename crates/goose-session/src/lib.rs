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

//! Shared SQL session, catalog runtime, and execution context for embedded and coordinator
//! surfaces.

pub mod context;
pub(crate) mod error;
pub(crate) mod stream;

pub use context::CatalogMetadata;
pub use context::QueryExecution;
pub use context::RuntimeContext;
pub use context::SampleLoadTable;
pub use context::SessionContext;
pub use context::SessionSnapshot;
pub use context::SqlOutput;
pub use context::StatementPlan;
pub use error::SessionError;
pub(crate) use error::SessionError as DataFrameError;
pub use stream::PlannedQuery;
pub use stream::RecordBatchStream;
