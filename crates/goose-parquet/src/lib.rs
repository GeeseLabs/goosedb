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

//! Synchronous Parquet decoding and predicate pushdown for Goose vectors.
//!
//! Open an immutable file with [`ParquetReader::from_file`] or a buffer with
//! [`ParquetReader::from_bytes`]. A custom [`ChunkRangeReader`] can also supply
//! ranges directly. Projection ordinals and filter names refer to the input schema.
//!
//! ```no_run
//! # fn example(file: std::fs::File) -> exn::Result<(), goose_parquet::IoError> {
//! use goose_ir::col;
//! use goose_ir::lit;
//! use goose_parquet::ParquetReadOptions;
//! use goose_parquet::ParquetReader;
//!
//! let reader = ParquetReader::from_file(file)?;
//! let batches = reader.read(&ParquetReadOptions {
//!     projection: Some(vec![0]),
//!     filters: vec![col("id").gte(lit(100_i64))],
//!     ..Default::default()
//! })?;
//! # Ok(())
//! # }
//! ```

pub mod chunk;
pub mod decoder;
pub mod endpoints;
pub mod filter;
pub mod metadata;
pub mod pruning;
pub mod reader;
pub mod schema;
pub mod variant;

use std::error::Error;
use std::io;

pub use chunk::ByteRange;
pub use chunk::BytesChunkReader;
pub use chunk::ChunkRangeReader;
pub use chunk::ColumnChunkSlice;
pub use chunk::FileChunkReader;
pub use goose_vector::IoError;
use parquet::errors::ParquetError;
pub use reader::ParquetReadOptions;
pub use reader::ParquetReader;

pub(crate) fn from_vector(err: exn::Exn<goose_vector::VectorError>) -> exn::Exn<IoError> {
    let code = err.code;
    let message = err.message.clone();
    err.raise(IoError::new(code, message))
}

pub fn parquet_error_to_io(error: ParquetError) -> IoError {
    decode_error_to_io("Parquet read failed", &error)
}

fn decode_error_to_io(context: &str, error: &(dyn Error + 'static)) -> IoError {
    let mut cause: Option<&dyn Error> = Some(error);
    while let Some(current) = cause {
        if let Some(typed) = current.downcast_ref::<IoError>() {
            return typed.clone();
        }
        if let Some(io) = current.downcast_ref::<io::Error>() {
            cause = io.get_ref().map(|inner| inner as &dyn Error);
        } else {
            cause = current.source();
        }
    }
    IoError::data_corruption(format!("{context}: {error}"))
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    use goose_function::stats::ColumnStats;
    use goose_ir::BinaryOp;
    use goose_ir::ScalarValue;
    use goose_vector::runtime_filter::RuntimeFilter;

    use crate::IoError;

    pub const MAX_PARQUET_FOOTER_BYTES: u64 = crate::metadata::MAX_PARQUET_FOOTER_BYTES;

    pub fn int96_to_micros(words: &[u32]) -> exn::Result<i64, IoError> {
        crate::schema::int96_to_micros(words)
    }

    pub fn estimate_rf_rg_selectivity(rf: &RuntimeFilter, col_stats: Option<&ColumnStats>) -> f64 {
        crate::filter::estimate_rf_rg_selectivity(rf, col_stats)
    }

    pub fn estimate_cmp_rg_selectivity(
        op: BinaryOp,
        lit: &ScalarValue,
        col_stats: Option<&ColumnStats>,
    ) -> Option<f64> {
        crate::filter::estimate_cmp_rg_selectivity(op, lit, col_stats)
    }
}
