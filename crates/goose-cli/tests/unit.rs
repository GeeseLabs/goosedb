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
    mod cache_settings;
    mod cli;
    mod client;
    mod config_diagnostic;
    mod config_layers;
    mod entry;
    mod error;
    mod flock;
    mod flock_profile;
    mod grant_cli;
    mod job;
    mod job_ref;
    mod mcp;
    mod output;
    mod profile;
    mod profile_export;
    mod profile_export_charts;
    mod profile_export_heap;
    mod profile_export_memory;
    mod profile_export_timeline;
    #[cfg(target_os = "linux")]
    mod profile_memory;
    mod profile_recorder;
    mod profile_samples;
    #[cfg(target_os = "linux")]
    mod profile_scheduler;
    mod repl;
    mod repl_commands;
    mod repl_helper;
    mod repl_history;
    mod repl_progress;
    mod serve;
    mod serve_worker_ops_flags;
    mod sql;
    mod tui;
    mod worker;
    mod workspace;
    mod workspace_edits;
    mod zero_sql;
}
