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

//! Pipeline execution tests grouped by the layer they exercise.

#[path = "pipeline_tests/decompose.rs"]
mod decompose;
#[path = "pipeline_tests/join_build.rs"]
mod join_build;
#[path = "pipeline_tests/join_filters.rs"]
mod join_filters;
#[path = "pipeline_tests/scheduling.rs"]
mod scheduling;
#[path = "pipeline_tests/semi_filter.rs"]
mod semi_filter;
#[path = "pipeline_tests/stage.rs"]
mod stage;
#[path = "pipeline_tests/topn_scan.rs"]
mod topn_scan;
