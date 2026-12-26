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

use goose_control::fuzzing::*;

/// Seeded byte mutations of the corpus, replayed on every test run.
#[test]
fn mutated_requests_parse_or_fail_cleanly() {
    const CASES: usize = 3000;
    let seeds = corpus();
    for seed in &seeds {
        fuzz_once(seed);
    }
    // SplitMix64, so each case is reproducible from its index.
    let mut state = 0x4854_5450_u64;
    let mut next = move || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) as usize
    };
    for case in 0..CASES {
        let mut input = seeds[case % seeds.len()].clone();
        for _ in 0..1 + next() % 4 {
            let at = next() % (input.len() + 1);
            match next() % 6 {
                0 if at < input.len() => input[at] ^= 1 << (next() % 8),
                1 if at < input.len() => {
                    let bytes = b"\r\n :%\0\x7f\xff?=&[";
                    input[at] = bytes[next() % bytes.len()];
                }
                2 => input.truncate(at),
                3 if at < input.len() => {
                    let end = (at + 1 + next() % 8).min(input.len());
                    input.drain(at..end);
                }
                4 => {
                    let header: &[u8] = [
                        b"Host: a\r\n".as_slice(),
                        b"Content-Length: 99999999999999999999\r\n",
                        b"Transfer-Encoding: chunked\r\n",
                        b"Content-Length: 70000\r\n",
                    ][next() % 4];
                    input.splice(at..at, header.iter().copied());
                }
                _ => input.insert(at, next() as u8),
            }
        }
        fuzz_once(&input);
    }
    fuzz_once(&[]);
}
