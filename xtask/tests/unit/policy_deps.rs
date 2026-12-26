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

use x::policy::deps::check_inheritance;

#[test]
fn members_inherit_all_dependency_kinds() {
    for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
        for prefix in ["", "target.'cfg(unix)'."] {
            let section = format!("[{prefix}{kind}]");
            check_inheritance(&format!(
                "{section}\na.workspace = true\nb = {{ workspace = true, features = ['extra'] }}"
            ))
            .unwrap();
            for spec in ["'1'", "{ version = '1' }", "{ path = '../local' }"] {
                let err = check_inheritance(&format!("{section}\na = {spec}")).unwrap_err();
                assert!(err.contains(kind) && err.contains("declare a "));
            }
        }
    }
}
