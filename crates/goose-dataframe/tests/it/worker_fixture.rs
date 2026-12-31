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

use std::sync::Arc;

use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_io::WorkerStorageProvider;

pub fn start_worker(
    config: ExecutionConfig,
    storage: Arc<dyn WorkerStorageProvider>,
) -> WorkerNode {
    WorkerNode::start_with_storage("127.0.0.1:0", config, storage).unwrap()
}

pub fn local_worker(config: ExecutionConfig) -> WorkerNode {
    start_worker(config, goose_lakehouse::io_storage_provider())
}
