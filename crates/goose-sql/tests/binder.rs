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

mod binder {
    pub mod support;

    mod catalog;
    mod cte;
    mod dml;
    mod etl_options;
    mod function;
    mod grouping;
    mod guardrails;
    mod interval;
    mod join;
    mod remote_rewrite;
    mod sample;
    mod scope;
    mod scope_pipeline;
    mod set_operation;
    mod sql_regressions;
    mod table_function;
    mod wide_schema_binder;
    mod window_frame;
}
