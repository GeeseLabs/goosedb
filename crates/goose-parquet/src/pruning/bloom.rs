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
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use parquet::DecodeResult;
use parquet::basic::Type;
use parquet::bloom_filter::Sbbf;
use parquet::bloom_filter::SbbfPushDecoder;

pub use super::ADAPTIVE_BAILOUT_PROBES;
use super::AtomicProbeBailout;
use super::IndexFile;
use crate::ByteRange;
use crate::IoError;
use crate::decoder::EarlyPredicate;

/// Largest Bloom filter region read for one column chunk. The footer's offset
/// and length are untrusted, so a larger region is treated as absent rather
/// than read.
const MAX_BLOOM_FILTER_BYTES: u64 = 4 * 1024 * 1024;

/// Largest IN list probed against an on-disk filter. Each value is hashed once
/// per surviving group while planning.
const MAX_BLOOM_PROBES: usize = 64;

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
        let candidates = tests.iter().filter_map(|test| match test {
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit,
            } => Some(std::slice::from_ref(lit)),
            EarlyPredicate::InSet(values)
                if !values.is_empty() && values.len() <= MAX_BLOOM_PROBES =>
            {
                Some(values.as_slice())
            }
            _ => None,
        });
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
                .all(|v| may_contain(filter, dtype, column.column_type(), v) == Some(false))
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
) -> exn::Result<Option<Sbbf>, IoError> {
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
) -> exn::Result<Option<Sbbf>, IoError> {
    let Some(mut decoder) = SbbfPushDecoder::try_new(column).map_err(crate::parquet_error_to_io)?
    else {
        return Ok(None);
    };
    loop {
        match decoder.try_decode().map_err(crate::parquet_error_to_io)? {
            DecodeResult::Data(filter) => return Ok((filter.num_blocks() != 0).then_some(filter)),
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
                decoder
                    .push_ranges(ranges, bytes)
                    .map_err(crate::parquet_error_to_io)?;
            }
        }
    }
}

// Hash the physical plain-encoded value. A literal with a different representation
// cannot prove absence until its comparison semantics have been established.
fn may_contain(
    filter: &Sbbf,
    dtype: &DataType,
    physical: Type,
    value: &ScalarValue,
) -> Option<bool> {
    match (dtype, physical, value) {
        (DataType::Utf8, Type::BYTE_ARRAY, ScalarValue::Utf8(s)) => {
            Some(filter.check(s.as_bytes()))
        }
        (
            DataType::Binary,
            Type::BYTE_ARRAY | Type::FIXED_LEN_BYTE_ARRAY,
            ScalarValue::Binary(s),
        ) => Some(filter.check(s.as_slice())),
        (DataType::Int8 | DataType::Int16 | DataType::Int32, Type::INT32, v) => {
            Some(filter.check(&i32::try_from(v.as_integer()?).ok()?.to_le_bytes()[..]))
        }
        (DataType::Int64, Type::INT64, v) => {
            Some(filter.check(&i64::try_from(v.as_integer()?).ok()?.to_le_bytes()[..]))
        }
        (DataType::UInt8, Type::INT32, ScalarValue::UInt8(n)) => {
            Some(filter.check(&u32::from(*n).to_le_bytes()[..]))
        }
        (DataType::UInt16, Type::INT32, ScalarValue::UInt16(n)) => {
            Some(filter.check(&u32::from(*n).to_le_bytes()[..]))
        }
        (DataType::UInt32, Type::INT32, ScalarValue::UInt32(n)) => {
            Some(filter.check(&n.to_le_bytes()[..]))
        }
        (DataType::UInt64, Type::INT64, ScalarValue::UInt64(n)) => {
            Some(filter.check(&n.to_le_bytes()[..]))
        }
        (DataType::Date32, Type::INT32, ScalarValue::Date32(d)) => {
            Some(filter.check(&d.to_le_bytes()[..]))
        }
        // Equal floats share one encoding except for the two zeros, so probe both.
        // NaN payloads differ in their bits, so a NaN literal never proves absence.
        (DataType::Float32, Type::FLOAT, ScalarValue::Float32(f)) if !f.is_nan() => Some(
            filter.check(&f.to_le_bytes()[..])
                || (*f == 0.0 && filter.check(&(-f).to_le_bytes()[..])),
        ),
        (DataType::Float32, Type::FLOAT, ScalarValue::Float64(d))
            if !d.is_nan() && f64::from(*d as f32) == *d =>
        {
            may_contain(filter, dtype, physical, &ScalarValue::Float32(*d as f32))
        }
        (DataType::Float64, Type::DOUBLE, ScalarValue::Float64(d)) if !d.is_nan() => Some(
            filter.check(&d.to_le_bytes()[..])
                || (*d == 0.0 && filter.check(&(-d).to_le_bytes()[..])),
        ),
        _ => None,
    }
}
