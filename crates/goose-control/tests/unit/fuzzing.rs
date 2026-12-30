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

use goose_control::fuzzing::fuzz_once;
use goose_test_utils::fuzz::Mutator;
use goose_test_utils::fuzz::Smoke;
use goose_test_utils::fuzz::http_corpus;

// Keep the original HTTP stream and round-robin order even as the replay corpus grows.
const HTTP_SEED: u64 = 0x4854_5450;
const ORIGINAL_REQUESTS: usize = 7;

#[test]
fn mutated_requests_parse_or_fail_cleanly() {
    let mut seeds = http_corpus();
    seeds.push(Vec::new());
    let smoke = Smoke::from_env(Smoke::DEFAULT_SEED ^ HTTP_SEED, 3000);
    let coverage = smoke.run_with(
        &seeds,
        |rng, case| mutate(rng, &seeds[case % ORIGINAL_REQUESTS]),
        fuzz_once,
    );
    assert_eq!(coverage.total(), seeds.len() + smoke.cases);
}

fn mutate(rng: &mut Mutator, request: &[u8]) -> Vec<u8> {
    let mut input = request.to_vec();
    let mut next = || rng.next_u64() as usize;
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
    input
}

#[test]
#[cfg(target_pointer_width = "64")]
fn historical_http_stream() {
    let seeds = http_corpus();
    let mut rng = Mutator::new(HTTP_SEED);
    let mut cases = (0..).map(|i| mutate(&mut rng, &seeds[i % ORIGINAL_REQUESTS]));
    assert_eq!(cases.nth(9).unwrap(), b"\xc6POST ");
}
