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

use goose_cli::test_utils as api;
use goose_control::TableAccess;
use goose_io::auth::Principal;

#[test]
fn catalog_access_policy_parses_maintain_roles_independently_of_writers() {
    let text = r#"
[access.catalogs.lake]
allow_roles = ["analyst"]
maintain_roles = ["compactor"]
write_roles = ["engineer"]
"#;
    let file: api::config::ServerConfigFile = toml::from_str(text).unwrap();
    let policy = api::config::load_access_policy(&file.access)
        .unwrap()
        .unwrap();

    let principal = |role: &str| {
        let mut p = Principal::operator();
        p.scopes.remove("cluster:admin");
        p.roles = vec![role.to_owned()];
        p
    };

    let analyst = principal("analyst");
    let compactor = principal("compactor");
    let engineer = principal("engineer");

    assert!(policy.allows("lake", &analyst, TableAccess::Select));
    assert!(!policy.allows("lake", &analyst, TableAccess::Maintain));
    assert!(!policy.allows("lake", &analyst, TableAccess::Write));

    assert!(policy.allows("lake", &compactor, TableAccess::Show));
    assert!(policy.allows("lake", &compactor, TableAccess::Select));
    assert!(policy.allows("lake", &compactor, TableAccess::Maintain));
    assert!(!policy.allows("lake", &compactor, TableAccess::Write));

    assert!(policy.allows("lake", &engineer, TableAccess::Maintain));
    assert!(policy.allows("lake", &engineer, TableAccess::Write));

    // Omitting maintain_roles while explicitly setting write_roles = [] grants no maintain access.
    let ro_text = r#"
[access.catalogs.archive]
allow_roles = ["analyst"]
write_roles = []
"#;
    let ro_file: api::config::ServerConfigFile = toml::from_str(ro_text).unwrap();
    let ro_policy = api::config::load_access_policy(&ro_file.access)
        .unwrap()
        .unwrap();
    assert!(ro_policy.allows("archive", &analyst, TableAccess::Select));
    assert!(!ro_policy.allows("archive", &analyst, TableAccess::Maintain));
    assert!(!ro_policy.allows("archive", &analyst, TableAccess::Write));

    // Static operator scopes include query:maintain.
    assert!(Principal::operator().scopes.contains("query:maintain"));
}
