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

mod aggregate_errors;
mod fanout;
mod narrow_types;
mod operator_profile;
mod probe_limit;
#[path = "../common/rows.rs"]
mod rows;
mod tile;
mod tile_expand;
mod tile_oracle;

#[test]
fn text_profile_preserves_recorded_cte_ids() {
    let profile = goose_exec::ExecutionProfile {
        root: Some(goose_exec::ExecutionProfileNode {
            kind: goose_exec::ProfileOperatorKind::MaterializeCte { id: Some(73) },
            operator: "MaterializeCte 73".into(),
            metrics: Default::default(),
            rf_meta: Default::default(),
            children: vec![],
        }),
        ..Default::default()
    };
    let text = goose_exec::CardinalityProfile::default().format_tree(&profile, false);
    assert!(text.contains("[1] MaterializeCte 73\n"), "{text}");
}
