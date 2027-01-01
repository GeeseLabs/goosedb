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

//! Single-writer ownership of an object-store state root.
//!
//! Each coordinator start advances `<state-uri>/lease.json` by one epoch with a
//! conditional write. Job IDs carry the epoch that issued them, so a later
//! epoch recognizes unfinished work from an earlier one without listing the
//! bucket, and an earlier epoch notices it has been replaced and stops writing.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_io::OpenDalObjectStore;
use parking_lot::Mutex;

use crate::ControlError;
use crate::history::now_epoch_ms_for_host;

/// Low bits of an epoch-scoped job ID that hold the per-epoch sequence.
const SEQ_BITS: u32 = 40;
const SEQ_MASK: u64 = (1 << SEQ_BITS) - 1;
/// The epoch occupies the remaining 24 bits of the `u64` ID value.
pub(crate) const MAX_EPOCH: u64 = (1 << (u64::BITS - SEQ_BITS)) - 1;
/// Concurrent starts retry the conditional write a bounded number of times.
const ACQUIRE_ATTEMPTS: usize = 8;
const LEASE_FILE: &str = "lease.json";

#[derive(serde::Serialize, serde::Deserialize)]
struct LeaseDocument {
    state_id: String,
    epoch: u64,
    holder: String,
    updated_at_ms: u64,
}

struct Held {
    epoch: u64,
    etag: String,
    next_seq: u64,
}

pub(crate) struct StateLease {
    pub(crate) global: Arc<goose_ir::GlobalContext>,
    remote: Arc<OpenDalObjectStore>,
    path: String,
    holder: String,
    state_id: String,
    first_epoch: u64,
    held: Mutex<Held>,
    lost: AtomicBool,
    lost_event: Arc<asyncband::event::ManualResetEvent>,
}

/// Packs an epoch and a per-epoch sequence into a job ID value.
pub(crate) fn pack(epoch: u64, seq: u64) -> u64 {
    debug_assert!((1..=MAX_EPOCH).contains(&epoch) && seq <= SEQ_MASK);
    (epoch << SEQ_BITS) | seq
}

/// Returns the epoch of an ID value issued by a lease. Time-based IDs keep a
/// non-zero millisecond timestamp in the upper 64 bits and yield `None`.
pub(crate) fn epoch_of(bits: u128) -> Option<u64> {
    let value = u64::try_from(bits).ok()?;
    let epoch = value >> SEQ_BITS;
    (epoch > 0).then_some(epoch)
}

fn encode(doc: &LeaseDocument) -> exn::Result<Vec<u8>, ControlError> {
    serde_json::to_vec(doc).map_err(|e| ControlError::internal(e.to_string()).into())
}

fn lost_error() -> ControlError {
    ControlError::cas_conflict("Coordinator lease was taken by a newer coordinator")
}

impl StateLease {
    /// Takes the next epoch of the state root, creating the lease on first use.
    pub(crate) fn acquire(
        global: Arc<goose_ir::GlobalContext>,
        remote: Arc<OpenDalObjectStore>,
        root: &str,
        holder: String,
    ) -> exn::Result<Arc<Self>, ControlError> {
        let path = format!("{root}/{LEASE_FILE}");
        for _ in 0..ACQUIRE_ATTEMPTS {
            let store = remote.clone();
            let key = path.clone();
            let current =
                goose_io::run_io_on(&global, async move { store.read_with_etag(&key).await })
                    .map_err(ControlError::from_io)?;
            let (state_id, epoch, expected) = match current {
                None => (goose_io::new_run_id_for_host(&global), 1, None),
                Some((etag, bytes)) => {
                    let doc: LeaseDocument = serde_json::from_slice(&bytes).map_err(|e| {
                        ControlError::internal(format!("Invalid coordinator lease: {e}"))
                    })?;
                    if doc.epoch >= MAX_EPOCH {
                        exn::bail!(ControlError::internal(format!(
                            "Coordinator lease epoch {} has no successor; use a new --state-uri",
                            doc.epoch
                        )));
                    }
                    (doc.state_id, doc.epoch + 1, Some(etag))
                }
            };
            let bytes = encode(&LeaseDocument {
                state_id: state_id.clone(),
                epoch,
                holder: holder.clone(),
                updated_at_ms: now_epoch_ms_for_host(&global),
            })?;
            let store = remote.clone();
            let key = path.clone();
            let written = goose_io::run_io_on(&global, async move {
                match expected {
                    None => store.write_if_not_exists_returning_etag(&key, bytes).await,
                    Some(etag) => {
                        store
                            .write_if_match_returning_etag(&key, &etag, bytes)
                            .await
                    }
                }
            })
            .map_err(ControlError::from_io)?;
            if let Some(etag) = written {
                log::info!("Coordinator {holder} holds state {state_id} at epoch {epoch}");
                return Ok(Arc::new(Self {
                    global,
                    remote,
                    path,
                    holder,
                    state_id,
                    first_epoch: epoch,
                    held: Mutex::new(Held {
                        epoch,
                        etag,
                        next_seq: 0,
                    }),
                    lost: AtomicBool::new(false),
                    lost_event: Arc::default(),
                }));
            }
        }
        exn::bail!(ControlError::cas_conflict(
            "Cannot take the coordinator lease while other coordinators keep starting"
        ))
    }

    pub(crate) fn state_id(&self) -> &str {
        &self.state_id
    }

    pub(crate) fn first_epoch(&self) -> u64 {
        self.first_epoch
    }

    /// Whether an ID epoch was issued by this coordinator, including epochs it
    /// advanced to after exhausting a sequence.
    pub(crate) fn issued(&self, epoch: u64) -> bool {
        (self.first_epoch..=self.held.lock().epoch).contains(&epoch)
    }

    pub(crate) fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_lost(&self) {
        self.lost_event.wait().await;
    }

    pub(crate) fn mark_lost(&self) {
        if !self.lost.swap(true, Ordering::AcqRel) {
            log::error!(
                "Coordinator {} lost state {} to a newer coordinator; stopping state writes",
                self.holder,
                self.state_id
            );
            self.lost_event.set();
        }
    }

    /// Issues the next job ID value. Exhausting an epoch's sequence takes the
    /// next epoch through the same conditional write used at start-up.
    pub(crate) fn next_id(&self) -> exn::Result<u64, ControlError> {
        if self.is_lost() {
            exn::bail!(lost_error());
        }
        let mut held = self.held.lock();
        if held.next_seq > SEQ_MASK {
            self.advance(&mut held)?;
        }
        let id = pack(held.epoch, held.next_seq);
        held.next_seq += 1;
        Ok(id)
    }

    fn advance(&self, held: &mut Held) -> exn::Result<(), ControlError> {
        if held.epoch >= MAX_EPOCH {
            exn::bail!(ControlError::internal(
                "Coordinator lease epochs are exhausted; use a new --state-uri"
            ));
        }
        let epoch = held.epoch + 1;
        let bytes = encode(&LeaseDocument {
            state_id: self.state_id.clone(),
            epoch,
            holder: self.holder.clone(),
            updated_at_ms: now_epoch_ms_for_host(&self.global),
        })?;
        let store = self.remote.clone();
        let key = self.path.clone();
        let expected = held.etag.clone();
        let written = goose_io::run_io_on(&self.global, async move {
            store
                .write_if_match_returning_etag(&key, &expected, bytes)
                .await
        })
        .map_err(ControlError::from_io)?;
        let Some(etag) = written else {
            self.mark_lost();
            exn::bail!(lost_error());
        };
        *held = Held {
            epoch,
            etag,
            next_seq: 0,
        };
        Ok(())
    }

    fn matches(&self, current: Option<&str>) -> bool {
        current.is_some_and(|etag| etag == self.held.lock().etag)
    }

    /// Confirms this coordinator still holds the lease before a state write.
    ///
    /// The check and the write are separate requests, so a replacement that
    /// starts in between can still observe one late write from this epoch.
    pub(crate) fn ensure_held(&self) -> exn::Result<(), ControlError> {
        if self.is_lost() {
            exn::bail!(lost_error());
        }
        let store = self.remote.clone();
        let key = self.path.clone();
        let current =
            goose_io::run_io_on(&self.global, async move { store.write_etag(&key).await })
                .map_err(ControlError::from_io)?;
        if !self.matches(current.as_deref()) {
            self.mark_lost();
            exn::bail!(lost_error());
        }
        Ok(())
    }

    /// Polls the lease so an idle coordinator also notices its replacement.
    pub(crate) fn watch(self: &Arc<Self>, every: Duration) {
        let lease = Arc::downgrade(self);
        // A timer-driven probe that issues one HEAD per interval and holds only a
        // weak reference, so it never runs query work and ends with the lease.
        crate::jobs::runtime(&self.global).spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(lease) = lease.upgrade() else {
                    return;
                };
                if lease.is_lost() {
                    return;
                }
                match lease.remote.write_etag(&lease.path).await {
                    Ok(current) if !lease.matches(current.as_deref()) => {
                        lease.mark_lost();
                        return;
                    }
                    Ok(_) => {}
                    Err(e) => log::warn!("Cannot check coordinator lease: {e}"),
                }
            }
        });
    }
}
