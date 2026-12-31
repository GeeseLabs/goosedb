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

//! Streaming `.goose` file writer accepting `goose_vector::RowVector` batches over
//! `goose_format::file::GooseContainerWriter`.

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;

use exn::Result;
use goose_format::catalog::SortKey;
use goose_format::catalog::WriteOptions;
use goose_format::file::GooseContainerWriter;
use goose_format::file::GooseFileWriteReceipt;
use goose_format::schema::GooseSchema;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::IoError;
use crate::goose_db::codec::stripe::StripeWriter;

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
    pub fn with_parallelism(mut self, parallelism: usize) -> Self {
        self.stripes.set_parallelism(parallelism);
        self
    }
}

impl<W: Seek + Write> GooseFileWriter<W> {
    pub fn new(
        out: W,
        schema: &Schema,
        options: WriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let stripe_opts = options.prepare(schema)?;
        let container = GooseContainerWriter::new(out, schema, options, sort_keys, metadata)?;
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
        options: WriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, IoError> {
        let stripe_opts = options.prepare(schema)?;
        let container =
            GooseContainerWriter::new_stream(out, schema, options, sort_keys, metadata)?;
        Ok(Self {
            container,
            ir_schema: schema.clone(),
            stripes: StripeWriter::new(schema, stripe_opts),
        })
    }

    pub fn with_assigned_field_ids(mut self, field_ids: &[i32]) -> Result<Self, IoError> {
        let schema = GooseSchema::from_ir_with_field_ids(&self.ir_schema, field_ids)?;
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
        self.container.finish()
    }
}
