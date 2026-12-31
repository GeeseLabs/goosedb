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

//! Memory accounting for `.goose` sink parts and shared Iceberg layout resolution cache.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fs::File;
use std::io::Cursor;
use std::io::Write;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_vector::RowVector;
use goose_vector::SinkMemoryReservation;
use goose_vector::SinkMemoryReservations;
use parking_lot::Mutex;

use crate::IoError;
use crate::goose_db::GooseFragment;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;

/// Copies of a stripe's rows alive while it is encoded: the buffered input slices, the
/// concatenated stripe, and its encoded pages.
pub(crate) const GOOSE_STRIPE_ENCODE_COPIES: usize = 3;

/// Bytes a `.goose` part's destination keeps in memory until the part is closed.
pub trait RetainedOutput {
    fn retained_bytes(&self) -> usize;
}

impl RetainedOutput for File {
    fn retained_bytes(&self) -> usize {
        0
    }
}

impl RetainedOutput for crate::opendal_store::upload::Upload {
    fn retained_bytes(&self) -> usize {
        // open_upload reserves the multipart buffers separately.
        0
    }
}

impl RetainedOutput for Cursor<Vec<u8>> {
    fn retained_bytes(&self) -> usize {
        self.get_ref().capacity()
    }
}

/// Query-pool charge for one `.goose` part: its schema and column summaries, one catalog entry
/// per flushed stripe, the rows buffered for the next stripe with the copies made while
/// encoding them, and the encoded bytes of a part staged in memory for upload.
pub struct GooseMemory {
    resize: SinkMemoryReservation,
    pub fixed: usize,
    stripe_footer: usize,
    target_work: usize,
    held: usize,
    /// Encoding grew the in-memory output past what the pool could still grant.
    over_budget: bool,
}

impl GooseMemory {
    pub fn new(make: &SinkMemoryReservations, schema: &Schema) -> exn::Result<Self, IoError> {
        let mut resize = (make.create)();
        // Schema, column summaries with their distinct-count sketches, and footer workspace.
        let fixed = schema.fields.iter().fold(2 * 1024usize, |sum, f| {
            sum.saturating_add(2 * 1024)
                .saturating_add(f.name.len().saturating_mul(4))
        });
        resize(fixed)?;
        Ok(Self {
            resize,
            fixed,
            stripe_footer: 256usize.saturating_add(schema.len().saturating_mul(1024)),
            target_work: make.target_work_bytes,
            held: fixed,
            over_budget: false,
        })
    }

    /// Catalog entries and in-memory output, which grow with every flushed stripe.
    pub fn encoded<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> usize {
        fragment
            .stripe_count()
            .saturating_mul(self.stripe_footer)
            .saturating_add(fragment.output().retained_bytes())
    }

    pub fn retained<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> usize {
        self.fixed.saturating_add(self.encoded(fragment))
    }

    pub fn charge(&mut self, bytes: usize) -> exn::Result<(), IoError> {
        (self.resize)(bytes)?;
        self.held = bytes;
        Ok(())
    }

    /// Records the part's memory after encoding, which can grow in-memory output past its
    /// estimate. When the pool cannot cover the growth, a part that can roll asks to be
    /// closed and one that cannot fails.
    fn settle(&mut self, bytes: usize, allow_roll: bool) -> exn::Result<(), IoError> {
        match self.charge(bytes) {
            Err(error) if allow_roll && error.code == ErrorCode::MemoryLimitExceeded => {
                self.over_budget = true;
                Ok(())
            }
            other => other,
        }
    }

    /// Writes rows from the front of `batch` and returns how many it wrote. Under memory
    /// pressure it encodes the buffered stripe early, then asks `relieve` to release another
    /// part, then stops early so the caller rolls the part when `allow_roll`, and finally
    /// narrows the rows written at once before failing with the pool's error. With
    /// `allow_roll` it also stops once `should_roll` holds.
    pub fn write<W: Write + RetainedOutput>(
        &mut self,
        fragment: &mut GooseFragment<W>,
        batch: &RowVector,
        allow_roll: bool,
        relieve: &mut dyn FnMut() -> exn::Result<bool, IoError>,
    ) -> exn::Result<usize, IoError> {
        let mut offset = 0;
        let mut rows = batch.num_rows;
        while offset < batch.num_rows {
            rows = rows.min(batch.num_rows - offset);
            let pending = fragment.pending_bytes();
            let incoming = batch.decoded_bytes_in_range(offset..offset + rows);
            let work = pending
                .saturating_add(incoming)
                .saturating_mul(GOOSE_STRIPE_ENCODE_COPIES);
            if work > self.target_work {
                if pending > 0 {
                    self.flush(fragment, allow_roll)?;
                    if self.over_budget {
                        break;
                    }
                    continue;
                }
                if rows > 1 {
                    rows = rows.div_ceil(2);
                    continue;
                }
            }
            if let Err(error) = self.charge(self.retained(fragment).saturating_add(work)) {
                if error.code != ErrorCode::MemoryLimitExceeded {
                    return Err(error);
                }
                if pending > 0 {
                    self.flush(fragment, allow_roll)?;
                    if self.over_budget {
                        break;
                    }
                    continue;
                }
                if relieve()? {
                    continue;
                }
                if allow_roll && fragment.stripe_count() > 0 {
                    return Ok(offset);
                }
                if rows > 1 {
                    rows = rows.div_ceil(2);
                    continue;
                }
                let detail = IoError::new(
                    error.code,
                    format!(
                        "{} (Goose writer {} stripes, {} bytes retained, next row {} bytes)",
                        error.message,
                        fragment.stripe_count(),
                        self.retained(fragment),
                        work
                    ),
                );
                return Err(error.raise(detail));
            }
            if rows == batch.num_rows {
                fragment.write_batch(batch)?;
            } else {
                fragment.write_batch(&batch.slice(offset, rows))?;
            }
            // Keep room to encode the buffered stripe even if other operators consume the
            // remaining pool.
            let held = self.retained(fragment).saturating_add(
                fragment
                    .pending_bytes()
                    .saturating_mul(GOOSE_STRIPE_ENCODE_COPIES),
            );
            offset += rows;
            self.settle(held, allow_roll)?;
            if allow_roll && self.should_roll(fragment) {
                break;
            }
        }
        Ok(offset)
    }

    pub fn flush<W: Write + RetainedOutput>(
        &mut self,
        fragment: &mut GooseFragment<W>,
        allow_roll: bool,
    ) -> exn::Result<(), IoError> {
        fragment.flush_stripe()?;
        let retained = self.retained(fragment);
        self.settle(retained, allow_roll)
    }

    /// Close a directory shard before its catalog and in-memory output exceed the soft
    /// working target, or once they outgrow the pool.
    pub fn should_roll<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> bool {
        self.over_budget
            || self.encoded(fragment) > self.target_work.max(self.stripe_footer.saturating_mul(4))
    }
}

/// What determines the Iceberg write layout the drivers of one sink run resolve.
#[derive(PartialEq, Eq)]
pub struct IcebergLayoutKey {
    pub run_id: String,
    pub target: String,
    pub write_mode: SinkWriteMode,
    pub requested: Option<IcebergDataFormat>,
    pub base_spec: Option<goose_ir::IcebergBaseSpec>,
    pub temporal_columns: BTreeMap<String, IcebergTemporalType>,
    pub schema: Schema,
}

/// Most Iceberg write layouts an instance keeps for the drivers of running sinks.
const SHARED_ICEBERG_WRITE_LAYOUTS: usize = 64;

type IcebergWriteLayout = (Arc<IcebergSchema>, IcebergDataFormat);
type IcebergLayoutSlot = Arc<Mutex<Option<IcebergWriteLayout>>>;

/// Layouts resolved for recent sink runs, oldest first. Every driver of a run opens a writer,
/// and without sharing each one would list and read the table metadata again.
pub(crate) type IcebergWriteLayouts = Mutex<VecDeque<(IcebergLayoutKey, IcebergLayoutSlot)>>;

/// Resolves the layout for `key` once per sink run. Concurrent drivers of the run wait for the
/// first resolution, and a failed one is retried by the next driver. A writer without a
/// shared run ID resolves its own layout.
#[cfg(feature = "test-utils")]
pub(crate) fn shared_iceberg_write_layout(
    key: Option<IcebergLayoutKey>,
    resolve: impl FnOnce() -> exn::Result<IcebergWriteLayout, IoError>,
) -> exn::Result<IcebergWriteLayout, IoError> {
    let host = crate::object_store::ambient_host();
    let lh = crate::LakehouseGlobalContext::of(&host);
    shared_iceberg_write_layout_in(&lh, key, resolve)
}

pub(crate) fn shared_iceberg_write_layout_in(
    lh: &crate::LakehouseGlobalContext,
    key: Option<IcebergLayoutKey>,
    resolve: impl FnOnce() -> exn::Result<IcebergWriteLayout, IoError>,
) -> exn::Result<IcebergWriteLayout, IoError> {
    let Some(key) = key.filter(|key| !key.run_id.is_empty()) else {
        return resolve();
    };
    let slot = {
        let mut layouts = lh.layouts.lock();
        match layouts.iter().find(|(candidate, _)| *candidate == key) {
            Some((_, slot)) => Arc::clone(slot),
            None => {
                if layouts.len() >= SHARED_ICEBERG_WRITE_LAYOUTS {
                    layouts.pop_front();
                }
                let slot = IcebergLayoutSlot::default();
                layouts.push_back((key, Arc::clone(&slot)));
                slot
            }
        }
    };
    let mut layout = slot.lock();
    if let Some(layout) = layout.as_ref() {
        return Ok(layout.clone());
    }
    let resolved = resolve()?;
    *layout = Some(resolved.clone());
    Ok(resolved)
}
