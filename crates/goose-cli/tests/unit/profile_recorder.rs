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

use api::profile::recorder::*;
use goose_cli::test_utils as api;
use goose_ir::timeline::Activity;

#[test]
fn nested_pool_work_inherits_only_the_submitting_operator() {
    use goose_exec::pool::MorselThreadPool;
    use goose_ir::timeline;

    // The CLI recorder and scheduler observer live for one process.
    const CHILD: &str = "GOOSE_TEST_PARALLEL_PROFILE";
    let ctx = goose_ir::GlobalContext::builder_from_host().build();
    if ctx.env_var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "unit::profile_recorder::nested_pool_work_inherits_only_the_submitting_operator",
            ])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    start(&ctx).unwrap();
    let pool = MorselThreadPool::for_host(&ctx);
    {
        let _build = timeline::enter(|| Activity::Compute {
            operator: "HashJoinBuild",
            instance: Some(17),
            rows: 73,
        });
        let _phase = timeline::phase("copy build columns");
        pool.scope(2, &|_| {
            let owner = current_operator().unwrap();
            assert_eq!(
                (owner.name, owner.instance, owner.phase),
                ("HashJoinBuild", 17, Some("copy build columns"))
            );
            {
                let _wait = timeline::enter(|| Activity::Wait("downstream"));
                assert!(current_operator().is_none());
            }
            assert_eq!(current_operator().unwrap().instance, 17);
        });
    }
    pool.scope(2, &|_| assert!(current_operator().is_none()));
    let rows = recorded_input_rows(17);
    assert_eq!(rows, 73);
}
