#!/usr/bin/env python3
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().with_name("check-test-tolerances.py")
SPEC = importlib.util.spec_from_file_location("check_test_tolerances", SCRIPT)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
import sys

sys.modules["check_test_tolerances"] = MOD
SPEC.loader.exec_module(MOD)


class CheckTestTolerancesTests(unittest.TestCase):
    def test_rust_flags_adhoc_abs_in_cfg_test_only(self) -> None:
        src = """
fn prod(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-6
}

#[cfg(test)]
mod tests {
    #[test]
    fn bad_test() {
        assert!((actual - expected).abs() < 1e-6);
    }
}
"""
        findings = MOD.check_rust("crates/goose-exec/src/foo.rs", src)
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].rule, "rust-epsilon-compare")
        self.assertEqual(findings[0].symbol, "bad_test")

    def test_rust_skips_canonical_comparison_module(self) -> None:
        src = "fn check(a: f64, b: f64) { assert!((a - b).abs() <= 1e-9); }\n"
        self.assertEqual(MOD.check_rust("crates/goose-test-kit/src/comparison.rs", src), [])

    def test_python_flags_isclose_abs_and_blanket_tol(self) -> None:
        src = """
import math
DEFAULT_ABS_TOL = 1e-6

def bad(a, b):
    return math.isclose(a, b) or abs(a - b) <= 1e-5
"""
        rules = {f.rule for f in MOD.check_python("scripts/bench/demo.py", src)}
        self.assertEqual(rules, {"py-blanket-tolerance", "py-approx-helper", "py-epsilon-compare"})

    def test_slt_policy_valid_and_invalid(self) -> None:
        valid = """
policy 2 ulp 4 parallel float reduction order varies
query IR
SELECT 1, 1.5
----
1 1.5
"""
        self.assertEqual(MOD.check_slt("tests/sqllogictest/ok.slt", valid), [])

        invalid = """
policy 1 ulp 2 non float column
query IR
SELECT 1, 1.5
----
1 1.5
"""
        findings = MOD.check_slt("tests/sqllogictest/bad.slt", invalid)
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].rule, "slt-policy")

    def test_allowlist_and_stale_detection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            test_rs = root / "crates" / "demo" / "tests" / "t.rs"
            test_rs.parent.mkdir(parents=True)
            test_rs.write_text("fn ok_est() { assert!((a - b).abs() < 0.05); }\n", encoding="utf-8")
            al = root / "scripts" / "test-tolerance-allowlist.json"
            al.parent.mkdir(parents=True)
            al.write_text(
                json.dumps(
                    [
                        {
                            "path": "crates/demo/tests/t.rs",
                            "rule": "rust-epsilon-compare",
                            "symbol": "ok_est",
                            "justification": "Statistical estimator error bound.",
                        },
                        {
                            "path": "crates/demo/tests/missing.rs",
                            "rule": "rust-epsilon-compare",
                            "symbol": "gone",
                            "justification": "Stale entry.",
                        },
                    ]
                ),
                encoding="utf-8",
            )
            violations = MOD.run(root)
            self.assertEqual(len(violations), 1)
            self.assertEqual(violations[0].rule, "stale-allowlist")


if __name__ == "__main__":
    unittest.main()
