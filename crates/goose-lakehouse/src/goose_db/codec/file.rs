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

//! Engine `.goose` file view and streaming `RowVector` file writer over
//! `goose_format::file::{GooseFileView, GooseContainerWriter}`.

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use bytes::Bytes;
use exn::Exn;
use exn::Result;
use goose_format::FormatError;
use goose_format::catalog::SortKey;
use goose_format::catalog::StripeView;
use goose_format::file::GooseContainerWriter;
use goose_format::file::GooseFileView as FormatFileView;
use goose_format::file::GooseFileWriteReceipt;
use goose_format::stripe::BlockSpan;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::IoError;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::schema::goose_schema_from_ir;
use crate::goose_db::codec::schema::goose_schema_from_ir_with_field_ids;
use crate::goose_db::codec::schema::goose_schema_to_ir;
use crate::goose_db::codec::stripe::StripeWriter;
use crate::goose_db::write::GooseWriteOptions;

/// Engine-side validated `.goose` file view carrying the decoded IR [`Schema`] alongside the
/// zero-copy [`goose_format::file::GooseFileView`].
#[derive(Clone, Debug)]
pub struct GooseFileView {
    inner: FormatFileView,
    pub ir_schema: Arc<Schema>,
}

impl Deref for GooseFileView {
    type Target = FormatFileView;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl GooseFileView {
    fn from_format(inner: FormatFileView) -> Result<Self, IoError> {
        let ir_schema = Arc::new(goose_schema_to_ir(&inner.schema)?);
        Ok(Self { inner, ir_schema })
    }

    #[cfg(feature = "test-utils")]
    pub fn open_bytes(bytes: &[u8]) -> Result<Self, IoError> {
        let inner = FormatFileView::open_bytes(bytes).into_io()?;
        Self::from_format(inner)
    }

    pub fn open_from_tail(
        file_len: u64,
        tail: &[u8],
        read_range: impl FnMut(u64, usize) -> Result<Bytes, IoError>,
    ) -> Result<Self, IoError> {
        Self::open_from_tail_with_reserve(file_len, tail, read_range, |_| Ok(()))
    }

    pub fn open_from_tail_with_reserve<G>(
        file_len: u64,
        tail: &[u8],
        mut read_range: impl FnMut(u64, usize) -> Result<Bytes, IoError>,
        reserve: impl FnOnce(usize) -> Result<G, IoError>,
    ) -> Result<Self, IoError> {
        let mut read_err: Option<Exn<IoError>> = None;
        let mut reserve_err: Option<Exn<IoError>> = None;
        let res = FormatFileView::open_from_tail_with_reserve(
            file_len,
            tail,
            |offset, size| match read_range(offset, size) {
                Ok(b) => Ok(b),
                Err(e) => {
                    let msg = e.message.clone();
                    read_err = Some(e);
                    Err(Exn::new(FormatError::transport(msg)))
                }
            },
            |bytes| match reserve(bytes) {
                Ok(g) => Ok(g),
                Err(e) => {
                    let msg = e.message.clone();
                    reserve_err = Some(e);
                    Err(Exn::new(FormatError::internal(msg)))
                }
            },
        );
        match res {
            Ok(inner) => Self::from_format(inner),
            Err(e) => Err(reserve_err
                .or(read_err)
                .unwrap_or_else(|| crate::goose_db::codec::error::format_exn_to_io(e))),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn from_footer_bytes(bytes: &[u8], data_end: u64) -> Result<Self, IoError> {
        let inner = FormatFileView::from_footer_bytes(bytes, data_end).into_io()?;
        Self::from_format(inner)
    }

    pub fn select_stripes(&self, ranges: &[(u32, u32)]) -> Result<Self, IoError> {
        let inner = self.inner.select_stripes(ranges).into_io()?;
        Ok(Self {
            inner,
            ir_schema: Arc::clone(&self.ir_schema),
        })
    }

    pub fn stripe(&self, idx: usize) -> Result<StripeView<'_>, IoError> {
        self.inner.stripe(idx).into_io()
    }

    pub fn cached_page_index_bytes(&self, span: &BlockSpan) -> Result<Option<Bytes>, IoError> {
        self.inner.cached_page_index_bytes(span).into_io()
    }

    pub fn validate_all_stripes(&self) -> Result<(), IoError> {
        self.inner.validate_all_stripes().into_io()
    }
}

/// Pure sequential streaming writer for an immutable single-table `.goose` file.
pub struct GooseFileWriter<W> {
    container: GooseContainerWriter<W>,
    ir_schema: Schema,
    stripes: StripeWriter,
}

impl<W> GooseFileWriter<W> {
    pub fn pending_bytes(&self) -> usize {
        self.stripes.pending_bytes()
    }

    pub fn estimated_bytes_written(&self) -> u64 {
        self.container
            .bytes_written()
            .saturating_add(self.stripes.pending_bytes() as u64)
    }

    pub fn stripe_count(&self) -> usize {
        self.container.stripe_count()
    }

    pub fn output(&self) -> &W {
        self.container.output()
    }

    /// Sets the maximum number of threads this writer may draw from the shared stripe-encoder
    /// budget when flushing multi-column stripes (`>= 4,096` rows).
    pub fn with_parallelism(
        mut self,
        parallelism: usize,
        active_threads: Option<Arc<AtomicUsize>>,
    ) -> Self {
        self.stripes.set_parallelism(parallelism, active_threads);
        self
    }
}

impl<W: Seek + Write> GooseFileWriter<W> {
    pub fn new(
        out: W,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let format_schema = goose_schema_from_ir(schema);
        let format_options = options.to_format_options();
        let stripe_opts = format_options.prepare(&format_schema).into_io()?;
        let container =
            GooseContainerWriter::new(out, format_schema, format_options, sort_keys, metadata)
                .into_io()?;
        Ok(Self {
            container,
            ir_schema: schema.clone(),
            stripes: StripeWriter::new(schema, stripe_opts),
        })
    }
}

impl<W: Write> GooseFileWriter<W> {
    /// Start a fresh stream. The first byte written must be byte zero of the object.
    pub fn new_stream(
        out: W,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let format_schema = goose_schema_from_ir(schema);
        let format_options = options.to_format_options();
        let stripe_opts = format_options.prepare(&format_schema).into_io()?;
        let container = GooseContainerWriter::new_stream(
            out,
            format_schema,
            format_options,
            sort_keys,
            metadata,
        )
        .into_io()?;
        Ok(Self {
            container,
            ir_schema: schema.clone(),
            stripes: StripeWriter::new(schema, stripe_opts),
        })
    }

    pub fn with_assigned_field_ids(mut self, field_ids: &[i32]) -> Result<Self, IoError> {
        let schema = goose_schema_from_ir_with_field_ids(&self.ir_schema, field_ids)?;
        self.container = self.container.with_assigned_schema(schema);
        Ok(self)
    }

    pub fn flush_stripe(&mut self) -> Result<(), IoError> {
        let (out, table) = self.container.parts_mut();
        self.stripes.flush_to_table(out, table)
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        let (out, table) = self.container.parts_mut();
        self.stripes.push_to_table(out, table, batch)
    }

    pub fn finish(mut self) -> Result<(W, GooseFileWriteReceipt), IoError> {
        self.flush_stripe()?;
        self.container.finish().into_io()
    }
}
