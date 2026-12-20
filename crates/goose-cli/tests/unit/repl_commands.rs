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

use api::repl::commands::*;
use goose_cli::test_utils as api;

#[test]
fn table_patterns_keep_snake_case_searches_literal() {
    assert!(table_matches("lake.user_events", "USER_EVENTS"));
    assert!(table_matches("user_events_v2", "user_events"));
    assert!(!table_matches("userXevents", "user_events"));
    assert!(table_matches("lake.user_events", "*.user_events"));
    assert!(!table_matches("lake.userXevents", "*.user_events"));
    assert!(table_matches("userXevents_v2", "user_events%"));
    assert!(table_matches("user_events", "user?events"));
}

#[test]
fn help_lists_backslash_question_and_expanded_terminator() {
    let text = help("").unwrap();
    assert!(text.contains("\\? .help"), "{text}");
    assert!(text.contains("\\G"), "{text}");
    assert!(text.contains(".q"), "{text}");
}
