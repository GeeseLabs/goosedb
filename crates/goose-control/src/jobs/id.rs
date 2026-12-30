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

//! Monotonic Crockford-base32 job ID generation, decoding, and epoch extraction.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use crate::jobs::lease;
use crate::now_epoch_ms;

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Share one monotonic sequence across all coordinators in this process.
static LAST_ID: Mutex<(u64, u16, u64)> = Mutex::new((0, 0, 0));

/// A restart can occur in the same millisecond or after a clock rollback.
/// Object-store jobs keep their independent lease epoch and sequence.
pub(crate) fn resume_after(id: &str) {
    if let Some(bits) = decode_job_id(id) {
        let mut last = LAST_ID.lock();
        *last = (*last).max(((bits >> 80) as u64, (bits >> 64) as u16, bits as u64));
    }
}

pub fn new_job_id() -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);

    let context = goose_ir::GlobalContext::current();
    if let Some(runtime) = context.simulation() {
        // Virtual time, a per-run tag, and the run's own sequence: replayable for a
        // seed and ordered by creation, independent of other runs in the process.
        let tag = goose_ir::runtime::EntropyDomain::Ids.derive_seed(runtime.seed()) as u16;
        let ms = u64::try_from(context.now_unix_millis()).unwrap_or(0);
        return encode_job_id(
            (u128::from(ms) << 80)
                | (u128::from(tag) << 64)
                | u128::from(runtime.next_sequence(goose_ir::runtime::EntropyDomain::Ids)),
        );
    }
    let now = now_epoch_ms();
    let mut state = LAST_ID.lock();
    let (last_ms, hi, lo) = &mut *state;
    if now > *last_ms || (*last_ms, *hi, *lo) == (0, 0, 0) {
        let mut hash = blake3::Hasher::new();
        // Include a random seed even if two hosts report identical clocks and process IDs.
        hash.update(
            &context
                .entropy_u64(goose_ir::runtime::EntropyDomain::Ids)
                .to_le_bytes(),
        );
        hash.update(&context.now_unix_nanos().to_le_bytes());
        hash.update(&std::process::id().to_le_bytes());
        hash.update(&SEQUENCE.fetch_add(1, Ordering::Relaxed).to_le_bytes());
        hash.update(goose_io::new_run_id().as_bytes());
        let digest = hash.finalize();
        *last_ms = now;
        *hi = u16::from_be_bytes(digest.as_bytes()[..2].try_into().unwrap());
        *lo = u64::from_be_bytes(digest.as_bytes()[2..10].try_into().unwrap());
    } else {
        *lo = lo.wrapping_add(1);
        if *lo == 0 {
            *hi = hi.wrapping_add(1);
            if *hi == 0 {
                *last_ms += 1;
            }
        }
    }
    let bits = (u128::from(*last_ms) << 80) | (u128::from(*hi) << 64) | u128::from(*lo);
    drop(state);
    encode_job_id(bits)
}

pub(crate) fn encode_job_id(bits: u128) -> String {
    let mut id = String::with_capacity(30);
    id.push_str("job_");
    for shift in (0..26).rev() {
        id.push(CROCKFORD[((bits >> (shift * 5)) & 31) as usize] as char);
    }
    id
}

fn decode_job_id(id: &str) -> Option<u128> {
    let digits = id.strip_prefix("job_").filter(|d| d.len() == 26)?;
    digits.bytes().try_fold(0u128, |bits, b| {
        let digit = CROCKFORD.iter().position(|&c| c == b)?;
        // 26 digits carry 130 bits; a value that does not fit 128 is not an ID.
        (bits >> 123 == 0).then_some((bits << 5) | digit as u128)
    })
}

/// Returns the lease epoch that issued `id`, or `None` for time-based IDs.
pub(crate) fn job_epoch(id: &str) -> Option<u64> {
    lease::epoch_of(decode_job_id(id)?)
}

pub fn is_valid_job_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 64
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub const CROCKFORD_FOR_TEST: &[u8; 32] = CROCKFORD;
