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

//! Shared non-rule support libraries used across optimizer rules: column binding
//! resolution, disjunction factoring, join membership analysis, additive offset
//! inversion, and outer-join null-rejection/aggregate helpers.

pub(crate) mod bindings;
pub(crate) mod disjunction;
pub(crate) mod membership;
pub(crate) mod offset;
pub(crate) mod outer;
pub(crate) mod outer_aggregate;
