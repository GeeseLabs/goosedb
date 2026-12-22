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
    use std::io;
    use std::io::Read;

    use goose_ir::ErrorCode;
    use goose_test_utils::fault::FailAfterNBytes;
    use goose_test_utils::fault::TruncatingReader;
    use goose_test_utils::fault::budget_thresholds;
    use goose_test_utils::fault::tight_memory_pool;
    use goose_test_utils::fault::truncation_cutoffs;

    #[test]
    fn truncating_reader_enforces_eof_io_error_and_short_read_matrix() {
        let payload: Vec<u8> = (0u8..64).collect();
        let cutoffs = truncation_cutoffs(payload.len());
        assert!(cutoffs.contains(&0) && cutoffs.contains(&(payload.len() - 1)));

        for &cutoff in &cutoffs {
            // Premature EOF mode across full and short-read chunk sizes.
            for chunk in [None, Some(3)] {
                let mut reader = TruncatingReader::truncate_at(payload.as_slice(), cutoff);
                if let Some(c) = chunk {
                    reader = reader.with_max_chunk(c);
                }
                let mut zero = [];
                assert_eq!(reader.read(&mut zero).unwrap(), 0);
                assert!(!reader.fault_triggered());

                let mut out = Vec::new();
                reader.read_to_end(&mut out).unwrap();
                assert_eq!(out, &payload[..cutoff]);
                assert_eq!(reader.bytes_read(), cutoff);
                assert!(reader.fault_triggered());
            }

            // Deterministic I/O error mode at exact byte boundary.
            let mut reader = TruncatingReader::fail_at(
                payload.as_slice(),
                cutoff,
                io::ErrorKind::UnexpectedEof,
                "injected stream cut",
            )
            .with_max_chunk(5);
            let mut prefix = Vec::new();
            let mut scratch = [0u8; 16];
            let err = loop {
                match reader.read(&mut scratch) {
                    Ok(0) => panic!("expected injected error at cutoff {cutoff}"),
                    Ok(n) => prefix.extend_from_slice(&scratch[..n]),
                    Err(err) => break err,
                }
            };
            assert_eq!(prefix, &payload[..cutoff]);
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
            assert!(err.to_string().contains("injected stream cut"));
            assert!(reader.fault_triggered());
        }

        // Empty payload produces no strict truncation cutoffs.
        assert!(truncation_cutoffs(0).is_empty());
    }

    #[test]
    fn fail_after_n_bytes_enforces_tight_budget_and_rollback_matrix() {
        let thresholds = budget_thresholds(64);
        assert_eq!(thresholds.first(), Some(&0));
        assert_eq!(thresholds.last(), Some(&64));

        for &budget in &thresholds {
            let harness = FailAfterNBytes::new(budget);
            assert_eq!(harness.budget_bytes(), budget);

            {
                let mut res = harness.reservation("fault_matrix");
                if budget > 0 {
                    res.try_grow(budget).unwrap();
                    assert_eq!(harness.reserved_bytes(), budget);
                    assert_eq!(harness.peak_bytes(), budget);
                }

                // Any growth past the ceiling fails without mutating reserved or peak bytes.
                let err = res.try_grow(1).unwrap_err();
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                assert_eq!(harness.reserved_bytes(), budget);
                assert_eq!(harness.peak_bytes(), budget);

                // Failed try_resize leaves the prior reservation intact.
                let err = res.try_resize(budget + 8).unwrap_err();
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                assert_eq!(harness.reserved_bytes(), budget);

                // Shrinking releases bytes immediately and admits subsequent growth.
                if budget >= 2 {
                    let half = budget / 2;
                    res.shrink(half);
                    assert_eq!(harness.reserved_bytes(), budget - half);
                    res.try_resize(budget).unwrap();
                    assert_eq!(harness.reserved_bytes(), budget);
                }
            }

            // Dropping the reservation rolls the pool cleanly back to zero.
            harness.assert_clean();
        }

        let pool = tight_memory_pool(32);
        assert_eq!(pool.limit_bytes(), 32);
        assert!(pool.is_bounded());
    }
}
