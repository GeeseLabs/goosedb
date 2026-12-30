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
    use goose_ir::ErrorCode;
    use goose_session::SessionContext;
    use goose_test_utils::TestUtilError;
    use goose_test_utils::run_slt_str;
    use goose_test_utils::test_utils::error_matches;

    fn run(sql: &str) -> exn::Result<(), TestUtilError> {
        run_slt_str(&mut SessionContext::new(), sql, "case")
    }

    #[test]
    fn real_columns_compare_exactly_by_default() {
        // 0.1 + 0.2 must be spelled with every round-trip digit; four places no longer pass.
        assert!(run("query R\nSELECT CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)\n----\n0.30000000000000004").is_ok());
        for wrong in ["0.3000", "0.3", "0.30000000000000003"] {
            let input =
                format!("query R\nSELECT CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)\n----\n{wrong}");
            let err = run(&input).unwrap_err();
            assert!(err.message.contains("0.30000000000000004"), "{err}");
        }
        // Decimals keep their scale and never pass through a float.
        assert!(run("query R\nSELECT CAST(1.5 AS DECIMAL(10, 2))\n----\n1.50").is_ok());
        assert!(run("query R\nSELECT CAST(1.5 AS DECIMAL(10, 2))\n----\n1.5").is_err());
        assert!(run("query R\nSELECT CAST(1.5 AS DECIMAL(10, 2))\n----\n1.5001").is_err());
        // Wide integers stay exact.
        assert!(run("query R\nSELECT 9007199254740993\n----\n9007199254740992").is_err());
        assert!(run("query R\nSELECT 'text'\n----\ntext").is_err());
    }

    #[test]
    fn real_columns_follow_sql_nan_and_signed_zero_equality() {
        assert!(
            run("query RR\nSELECT CAST('NaN' AS DOUBLE), CAST(-0.0 AS DOUBLE)\n----\nNaN 0")
                .is_ok()
        );
        assert!(run("query R\nSELECT CAST('inf' AS DOUBLE)\n----\ninf").is_ok());
        assert!(run("query R\nSELECT CAST('-inf' AS DOUBLE)\n----\ninf").is_err());
    }

    #[test]
    fn policies_bound_only_named_float_columns_of_the_next_query() {
        let sum = "SELECT 'a b', CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)";
        let policy = "policy 2 ulp 1 partial sums merge in arbitrary order";
        assert!(run(&format!("{policy}\nquery TR\n{sum}\n----\na b 0.3")).is_ok());
        // The bound is inclusive and does not leak into the next query.
        assert!(
            run(&format!(
                "{policy}\nquery TR\n{sum}\n----\na b 0.3\n\nquery TR\n{sum}\n----\na b 0.3"
            ))
            .is_err()
        );
        // 0.29999999999999993 lies two ULPs below the computed 0.30000000000000004.
        assert!(
            run(&format!(
                "{policy}\nquery TR\n{sum}\n----\na b 0.29999999999999993"
            ))
            .is_err()
        );
        // Text columns keep their exact boundaries.
        assert!(run(&format!("{policy}\nquery TR\n{sum}\n----\na  0.3")).is_err());
        for (bad, reason) in [
            (
                "policy 1 ulp 1 partial sums merge in arbitrary order\nquery R\nSELECT 1\n----\n1",
                "float column",
            ),
            (
                "policy 1 ulp 1 partial sums merge in arbitrary order\nquery R\nSELECT CAST(1.5 AS DECIMAL(4, 1))\n----\n1.5",
                "float column",
            ),
            (
                "policy 1 ulp 0 partial sums merge\nquery R\nSELECT 1.0\n----\n1",
                "positive integer",
            ),
            (
                "policy 1 relative -1e-9 sums merge arbitrarily\nquery R\nSELECT 1.0\n----\n1",
                "(0, 1)",
            ),
            (
                "policy 1 relative inf sums merge arbitrarily\nquery R\nSELECT 1.0\n----\n1",
                "(0, 1)",
            ),
            (
                "policy 1 ulp 4 because\nquery R\nSELECT 1.0\n----\n1",
                "three words",
            ),
            (
                "policy 0 ulp 4 partial sums merge\nquery R\nSELECT 1.0\n----\n1",
                "1-based",
            ),
            (
                "policy 1 ulp 4 partial sums merge\nstatement ok\nSELECT 1",
                "must precede",
            ),
            (
                "policy 1 fuzzy 4 partial sums merge\nquery R\nSELECT 1.0\n----\n1",
                "unknown policy kind",
            ),
        ] {
            let err = run(bad).unwrap_err();
            assert!(err.message.contains(reason), "{bad}: {err}");
        }
    }

    #[test]
    fn rowsort_matches_rows_one_to_one_with_duplicates() {
        let sql = "query I rowsort\nSELECT * FROM (VALUES (1), (1), (2)) t(x)\n----";
        assert!(run(&format!("{sql}\n2\n1\n1")).is_ok());
        assert!(run(&format!("{sql}\n2\n2\n1")).is_err());
    }

    #[test]
    fn malformed_expectations_cannot_pass_on_empty_results() {
        let mut ctx = SessionContext::new();
        for (input, reason) in [
            ("statement error\n", "missing SQL"),
            ("plan_optimized\nSELECT 1\n----", "missing expectations"),
            (
                "query I sorted\nSELECT 1 WHERE false\n----",
                "invalid query sort mode",
            ),
            ("query II\nSELECT 1 WHERE false\n----", "declares 2 columns"),
        ] {
            let err = run_slt_str(&mut ctx, input, "case").unwrap_err();
            assert!(err.message.contains(reason), "{err}");
        }
    }

    #[test]
    fn statement_error_patterns_accept_codes_aliases_and_substrings() {
        let overflow = ErrorCode::Overflow;
        assert!(error_matches("", overflow, "Arithmetic overflow"));
        assert!(error_matches(
            "OvErFlOw arithmetic",
            overflow,
            "Arithmetic overflow"
        ));
        assert!(error_matches(
            "divider must",
            ErrorCode::DivisionByZero,
            "The divider must be nonzero"
        ));
        assert!(error_matches(
            "OutOfMemory buffer",
            ErrorCode::MemoryLimitExceeded,
            "Buffer budget exceeded"
        ));
        assert!(error_matches(
            "memory_limit_exceeded",
            ErrorCode::MemoryLimitExceeded,
            "Budget"
        ));
        assert!(!error_matches(
            "limit_exceeded",
            ErrorCode::MemoryLimitExceeded,
            "Budget"
        ));
        assert!(!error_matches(
            "Overflow division",
            overflow,
            "Arithmetic overflow"
        ));
        assert!(!error_matches(
            "Overflow",
            ErrorCode::InvalidSql,
            "Arithmetic overflow"
        ));
    }

    #[test]
    fn invalid_statement_directives_and_wrong_errors_fail() {
        let mut ctx = SessionContext::new();
        for directive in ["statement", "statement surprise", "statement ok extra"] {
            let input = format!("{directive}\nSELECT 1");
            assert!(
                run_slt_str(&mut ctx, &input, "test")
                    .unwrap_err()
                    .message
                    .contains("expected 'statement ok'")
            );
        }
        let error =
            run_slt_str(&mut ctx, "statement error Overflow\nSELECT 1 / 0", "test").unwrap_err();
        assert!(error.message.contains("division_by_zero"), "{error}");
        let error = run_slt_str(&mut ctx, "statement error\nSELECT 1", "test").unwrap_err();
        assert!(error.message.contains("unexpectedly succeeded"), "{error}");
    }
}
