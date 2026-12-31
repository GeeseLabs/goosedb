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

use goose_exec::{ExecutionConfig, UdfRegistry};
use goose_session::SessionContext;
use goose_sql::SchemaProvider;
use std::sync::Arc;

#[test]
fn forks_borrow_the_same_startup_registry() {
    let registry = Arc::new(UdfRegistry::default());
    let session = SessionContext::with_config(ExecutionConfig {
        udf_registry: registry.clone(),
        ..Default::default()
    });
    for ctx in [session.fork(), session.fork_for_inspection(), session] {
        assert!(std::ptr::eq(ctx.udf_registry().unwrap(), registry.as_ref()));
    }
}
