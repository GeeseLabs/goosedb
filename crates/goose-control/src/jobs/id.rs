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

use crate::history::now_epoch_ms_for_host;
use crate::jobs::lease;

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const TIMESTAMP_48_MASK: u64 = 0xFFFF_FFFF_FFFF;

/// Process-wide lock-free `(ms_48 << 16) | hi_16` floor for free-standing ID calls.
static PROCESS_IDS_HEAD: AtomicU64 = AtomicU64::new(0);
/// Process-wide lock-free sequence mixed into per-call 64-bit random tails.
static PROCESS_IDS_SEQ: AtomicU64 = AtomicU64::new(0);

/// Instance-owned lock-free monotonic Crockford-base32 ULID generator.
///
/// Packs the 48-bit millisecond timestamp and upper 16-bit sequence/tag word into a single
/// `AtomicU64` (`(ms_48 << 16) | hi_16`) updated via lock-free CAS, eliminating global mutex
/// contention across concurrent queries and coordinator instances.
#[derive(Default)]
pub struct JobIdGenerator {
    packed_head: AtomicU64,
    sequence: AtomicU64,
}

impl JobIdGenerator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Advances this generator past `id` so subsequent IDs sort strictly after recovered state.
    pub fn resume_after(&self, id: &str) {
        resume_after_atom(&self.packed_head, id);
    }

    /// Generates the next monotonic Crockford-base32 job ID using `context` for clock/entropy.
    pub fn next(&self, context: &goose_ir::GlobalContext) -> String {
        next_from_atomics(&self.packed_head, &self.sequence, context)
    }
}

fn resume_after_atom(head_atom: &AtomicU64, id: &str) {
    if let Some(bits) = decode_job_id(id) {
        let floor = (bits >> 64) as u64;
        head_atom.fetch_max(floor, Ordering::AcqRel);
    }
}

fn next_from_atomics(
    head_atom: &AtomicU64,
    seq_atom: &AtomicU64,
    context: &goose_ir::GlobalContext,
) -> String {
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
    let now_ms = now_epoch_ms_for_host(context) & TIMESTAMP_48_MASK;
    let seq = seq_atom.fetch_add(1, Ordering::Relaxed);
    let mut hash = blake3::Hasher::new();
    // Include a random seed even if two hosts report identical clocks and process IDs.
    hash.update(
        &context
            .entropy_u64(goose_ir::runtime::EntropyDomain::Ids)
            .to_le_bytes(),
    );
    hash.update(&context.now_unix_nanos().to_le_bytes());
    hash.update(&std::process::id().to_le_bytes());
    hash.update(&seq.to_le_bytes());
    let digest = hash.finalize();
    // Reserve the upper bit on fresh milliseconds so at least 32,768 intra-ms calls increment
    // without carrying into the next millisecond.
    let rand_hi = u16::from_be_bytes(digest.as_bytes()[..2].try_into().unwrap()) & 0x7FFF;
    let rand_lo = u64::from_be_bytes(digest.as_bytes()[2..10].try_into().unwrap());

    let mut prev = head_atom.load(Ordering::Acquire);
    let next_head = loop {
        let prev_ms = prev >> 16;
        let candidate = if now_ms > prev_ms {
            (now_ms << 16) | u64::from(rand_hi)
        } else {
            prev.saturating_add(1)
        };
        match head_atom.compare_exchange_weak(prev, candidate, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => break candidate,
            Err(actual) => prev = actual,
        }
    };
    encode_job_id((u128::from(next_head) << 64) | u128::from(rand_lo))
}

/// A restart can occur in the same millisecond or after a clock rollback.
/// Object-store jobs keep their independent lease epoch and sequence.
pub(crate) fn resume_after(id: &str) {
    resume_after_atom(&PROCESS_IDS_HEAD, id);
}

/// Generates a monotonic Crockford-base32 job ID from an explicit [`goose_ir::GlobalContext`].
pub fn new_job_id_for_host(context: &goose_ir::GlobalContext) -> String {
    next_from_atomics(&PROCESS_IDS_HEAD, &PROCESS_IDS_SEQ, context)
}

pub fn new_job_id() -> String {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    new_job_id_for_host(&host)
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

/// Crockford Base32 alphabet used when encoding sortable job identifiers.
#[cfg(feature = "test-utils")]
pub const CROCKFORD_FOR_TEST: &[u8; 32] = CROCKFORD;
