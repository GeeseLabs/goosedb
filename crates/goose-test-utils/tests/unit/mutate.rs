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

mod tests {
    use std::process::Command;

    use goose_ir::GlobalContext;
    use goose_test_utils::fuzz::Smoke;
    use goose_test_utils::fuzz::smoke;
    use goose_test_utils::test_utils::MAX_INPUT_BYTES;

    #[test]
    fn mutations_are_deterministic_and_bounded() {
        let corpus = vec![b"SELECT 1".to_vec(), vec![0; 32]];
        let mut first = Vec::new();
        let mut second = Vec::new();
        smoke(7, 200, &corpus, |input| first.push(input.to_vec()));
        smoke(7, 200, &corpus, |input| second.push(input.to_vec()));
        assert_eq!(first, second);
        assert_eq!(first.len(), 202);
        assert!(first.iter().all(|input| input.len() <= MAX_INPUT_BYTES));
        assert!(first.iter().skip(2).any(|input| !corpus.contains(input)));
    }

    #[test]
    fn panics_report_the_failing_input() {
        const CHILD: &str = "GOOSE_SMOKE_PANIC_CHILD";
        if let Some(mode) = GlobalContext::current().env_var(CHILD) {
            let corpus = [vec![1, 2, 3]];
            if mode == "raw" {
                smoke(12, 1, &corpus, |_| panic!("original"));
            } else {
                Smoke::from_env(5, 1).run(&corpus, |_| panic!("original"));
            }
            return;
        }

        for (mode, derived) in [("raw", 12), ("target", 9)] {
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "mutate::tests::panics_report_the_failing_input"])
                .env_remove("RUST_TEST_NOCAPTURE")
                .env(CHILD, mode)
                .env("GOOSE_FUZZ_SMOKE_SEED", "12")
                .output()
                .unwrap();
            assert!(!output.status.success());
            let log = String::from_utf8_lossy(&output.stdout);
            assert!(log.contains("original"), "{log}");
            assert!(
                log.contains(&format!(
                    "fuzz case 0 (user seed 12, derived seed {derived})"
                )),
                "{log}"
            );
            assert!(log.contains("input: 010203"), "{log}");
        }
    }
}
