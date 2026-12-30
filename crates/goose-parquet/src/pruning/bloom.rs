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

use bytes::Bytes;
use goose_function::predicate::MAX_BLOOM_PROBES;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::hash::xxh64;
use goose_vector::runtime_filter::SBBF_BLOCK_BYTES;
use goose_vector::runtime_filter::Sbbf256;
use parquet::DecodeResult;
use parquet::basic::Type;
use parquet::bloom_filter::SbbfPushDecoder;

use crate::ByteRange;
use crate::IoError;
use crate::decoder::EarlyPredicate;
pub use crate::pruning::ADAPTIVE_BAILOUT_PROBES;
use crate::pruning::AtomicProbeBailout;
use crate::pruning::IndexFile;

/// Largest Bloom filter region read for one column chunk. The footer's offset
/// and length are untrusted, so a larger region is treated as absent rather
/// than read.
const MAX_BLOOM_FILTER_BYTES: u64 = 4 * 1024 * 1024;

/// Shared adaptive state tracking whether on-disk Bloom filter reads are pruning
/// row groups for each predicate column.
#[derive(Debug, Default)]
pub struct BloomProbeState {
    columns: Vec<AtomicProbeBailout>,
}

impl BloomProbeState {
    pub fn for_columns(num_columns: usize) -> Self {
        Self {
            columns: (0..num_columns)
                .map(|_| AtomicProbeBailout::default())
                .collect(),
        }
    }

    #[inline]
    fn is_disabled(&self, root: usize) -> bool {
        self.columns
            .get(root)
            .is_some_and(|st| st.is_disabled(ADAPTIVE_BAILOUT_PROBES))
    }

    #[inline]
    fn record_probe(&self, root: usize, excluded: bool) {
        if let Some(st) = self.columns.get(root) {
            st.record(excluded);
        }
    }

    pub fn probes(&self, root: usize) -> usize {
        self.columns.get(root).map_or(0, AtomicProbeBailout::probes)
    }

    pub fn pruned(&self, root: usize) -> usize {
        self.columns.get(root).map_or(0, AtomicProbeBailout::pruned)
    }
}

/// Whether the on-disk Bloom filters prove that no row of `group` satisfies the
/// conjunction of `predicates`. Called only for groups that survive zone maps,
/// so a filter is fetched for a column only when one of its equality or IN
/// predicates can be tested. Any failure to obtain a filter keeps the group.
pub fn excludes(
    file: &IndexFile<'_>,
    root_leaf_ranges: &[std::ops::Range<usize>],
    group: usize,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    mut load: impl FnMut(&[ByteRange]) -> exn::Result<Vec<Bytes>, IoError>,
    state: &BloomProbeState,
) -> exn::Result<bool, IoError> {
    let row_group = file.metadata.row_group(group);
    for (root, tests) in predicates {
        if state.is_disabled(*root) {
            continue;
        }
        let range = &root_leaf_ranges[*root];
        if range.len() != 1 {
            continue;
        }
        let column = row_group.column(range.start);
        if column.bloom_filter_offset().is_none()
            || !matches!(
                crate::schema::scalar_encoding(column.column_descr()),
                Ok(None)
            )
        {
            continue;
        }
        let dtype = &file.file_schema.field(*root).data_type;
        let candidates = tests
            .iter()
            .filter_map(|test| test.bloom_probes(dtype, MAX_BLOOM_PROBES));
        let mut filter = None;
        for values in candidates {
            if filter.is_none() {
                filter = read_filter(file, column, &mut load)?;
            }
            let Some(filter) = &filter else {
                break;
            };
            if values
                .iter()
                .all(|v| !may_contain(filter, column.column_type(), v))
            {
                state.record_probe(*root, true);
                return Ok(true);
            }
        }
        if filter.is_some() {
            state.record_probe(*root, false);
        }
    }
    Ok(false)
}

fn read_filter(
    file: &IndexFile<'_>,
    column: &parquet::file::metadata::ColumnChunkMetaData,
    load: &mut impl FnMut(&[ByteRange]) -> exn::Result<Vec<Bytes>, IoError>,
) -> exn::Result<Option<Sbbf256<Bytes>>, IoError> {
    match decode_filter(file, column, load) {
        Ok(filter) => Ok(filter),
        // A filter only skips work, so a failed read or a malformed header keeps
        // the group and the data pages report any real damage. Cancellation
        // still ends the query.
        Err(error) if error.code == ErrorCode::Cancelled => Err(error),
        Err(_) => Ok(None),
    }
}

fn decode_filter(
    file: &IndexFile<'_>,
    column: &parquet::file::metadata::ColumnChunkMetaData,
    load: &mut impl FnMut(&[ByteRange]) -> exn::Result<Vec<Bytes>, IoError>,
) -> exn::Result<Option<Sbbf256<Bytes>>, IoError> {
    let Some(mut decoder) = SbbfPushDecoder::try_new(column).map_err(crate::parquet_error_to_io)?
    else {
        return Ok(None);
    };
    let mut last = Bytes::new();
    loop {
        match decoder.try_decode().map_err(crate::parquet_error_to_io)? {
            DecodeResult::Data(filter) => {
                // The decoder validates the header and exact length. Its last request is
                // either the entire filter or just its bitset when the length was omitted.
                let len = filter.num_blocks() * SBBF_BLOCK_BYTES;
                let Some(start) = last.len().checked_sub(len) else {
                    return Ok(None);
                };
                return Ok(Sbbf256::new(last.slice(start..)));
            }
            DecodeResult::Finished => return Ok(None),
            DecodeResult::NeedsData(ranges) => {
                let mut requests = Vec::with_capacity(ranges.len());
                for range in &ranges {
                    if range.end > file.file_size
                        || range.start > range.end
                        || range.end - range.start > MAX_BLOOM_FILTER_BYTES
                    {
                        return Ok(None);
                    }
                    requests.push(ByteRange::new(
                        range.start,
                        (range.end - range.start) as usize,
                    ));
                }
                let bytes = load(&requests)?;
                let [chunk] = bytes.as_slice() else {
                    return Ok(None);
                };
                last = chunk.clone();
                decoder
                    .push_ranges(ranges, bytes)
                    .map_err(crate::parquet_error_to_io)?;
            }
        }
    }
}

/// Parquet uses seed-zero XXH64 of the physical plain encoding. Keep the group
/// when the column has no supported encoding for the normalized probe.
fn may_contain(filter: &Sbbf256<Bytes>, physical: Type, value: &ScalarValue) -> bool {
    let check = |bytes: &[u8]| filter.might_contain(xxh64(bytes, 0));
    match (physical, value) {
        (Type::BYTE_ARRAY, ScalarValue::Utf8(s)) => check(s.as_bytes()),
        (Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY, ScalarValue::Binary(s)) => check(s),
        (Type::INT32, ScalarValue::Int8(n)) => check(&i32::from(*n).to_le_bytes()),
        (Type::INT32, ScalarValue::Int16(n)) => check(&i32::from(*n).to_le_bytes()),
        (Type::INT32, ScalarValue::Int32(n) | ScalarValue::Date32(n)) => check(&n.to_le_bytes()),
        (Type::INT64, ScalarValue::Int64(n)) => check(&n.to_le_bytes()),
        (Type::INT32, ScalarValue::UInt8(n)) => check(&u32::from(*n).to_le_bytes()),
        (Type::INT32, ScalarValue::UInt16(n)) => check(&u32::from(*n).to_le_bytes()),
        (Type::INT32, ScalarValue::UInt32(n)) => check(&n.to_le_bytes()),
        (Type::INT64, ScalarValue::UInt64(n)) => check(&n.to_le_bytes()),
        // Writers can store either sign even though the probe is canonical.
        (Type::FLOAT, ScalarValue::Float32(f)) => {
            check(&f.to_le_bytes()) || (*f == 0.0 && check(&(-0.0f32).to_le_bytes()))
        }
        (Type::DOUBLE, ScalarValue::Float64(d)) => {
            check(&d.to_le_bytes()) || (*d == 0.0 && check(&(-0.0f64).to_le_bytes()))
        }
        _ => true,
    }
}
