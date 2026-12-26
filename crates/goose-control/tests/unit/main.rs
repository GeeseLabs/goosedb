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

#[path = "../it/common"]
mod common {
    #[expect(
        dead_code,
        reason = "shared mock S3 harness used by notebook unit tests"
    )]
    pub mod mock_s3;

    pub fn workspace(dsl: &str) -> goose_io::workspace::WorkspaceSpec {
        goose_io::workspace::WorkspaceSpec::parse(dsl).unwrap()
    }
}

mod authz;
mod catalog;
mod catalog_maintenance;
mod catalog_refresh;
mod cluster;
mod execution;
mod fuzzing;
mod history;
mod http_protocol;
mod http_server_deadlines;
mod http_server_discovery;
mod http_server_jobs;
mod http_server_query;
mod jobs;
mod jobs_live;
mod jobs_results;
mod jobs_view;
mod local_admission;
mod metrics;
mod notebooks;
mod planning;
mod pool;
mod routing;
mod shuffle;
mod worker_bootstrap;
mod ws;
