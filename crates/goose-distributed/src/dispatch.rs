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

//! Distributed stage dispatch policies, dynamic work-lease descriptors, cross-stage scan
//! bloom metadata, and coordinator dispatch observation hooks.

pub use goose_exec::stage::DispatchEvent;
pub use goose_exec::stage::DispatchObserver;
pub use goose_exec::stage::StageScanBloom;
pub use goose_exec::stage::StageSplitPolicy;
pub use goose_exec::stage::WorkLeaseSpec;
pub use goose_exec::stage::WorkLeaseUnitKind;
