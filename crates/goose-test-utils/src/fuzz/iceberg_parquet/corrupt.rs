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

//! Structure-aware Parquet bit-flip and truncation resilience pass.
//!
//! Targets page headers, level/payload streams, Thrift footers, `ColumnIndex` / `OffsetIndex`
//! regions, Bloom filters, and general `Mutator` edits on generated multi-encoding & nested
//! Parquet files, asserting zero panics, zero OOM capacity explosions, and zero internal errors.

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::panic::resume_unwind;

use goose_io::IoError;
use goose_io::ParquetTableSource;
use goose_io::test_utils::parquet_reader::bytes::Bytes;
use goose_io::test_utils::parquet_reader::footer_length;
use goose_io::test_utils::parquet_reader::goose_parquet::ParquetReadOptions;
use goose_io::test_utils::parquet_reader::goose_parquet::ParquetReader;
use goose_ir::ErrorCode;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::runtime::SplitMix64;
use goose_vector::ScanPlanRequest;
use goose_vector::TableSource;

use super::generator::GeneratedParquetFile;
use crate::fuzz::Mutator;

const MAX_CORRUPT_MORSELS: usize = 16;
const BOUNDARY_INJECTIONS: [&[u8]; 6] = [
    &[0xff; 4],
    &[0x80, 0x80, 0x80, 0x80, 0x0f],
    &[0xfe, 0xff, 0xff, 0xff, 0x0f],
    &[0x00; 4],
    &i32::MAX.to_le_bytes(),
    &u32::MAX.to_le_bytes(),
];

pub fn exercise_corruptions(generated: &GeneratedParquetFile, rng: &mut SplitMix64) -> usize {
    let base = generated.bytes.as_ref();
    let meta = &generated.metadata;
    let mut mutator = Mutator::new(rng.next_u64());
    let corpus = [base.to_vec()];
    let mut count = 0usize;

    let mut run_case = |label: &str, candidate: Vec<u8>| {
        count += 1;
        let bytes = Bytes::from(candidate);
        if let Err(payload) =
            catch_unwind(AssertUnwindSafe(|| probe_corrupt_parquet(bytes.clone())))
        {
            let msg = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("non-string panic payload");
            resume_unwind(Box::new(format!(
                "corrupt Parquet {label} panicked ({}, len={}): {msg}",
                generated.summary,
                bytes.len(),
            )));
        }
    };

    // 1. Targeted page-header & level-stream corruptions (keeping footer intact).
    if meta.num_row_groups() > 0 {
        let rg = meta.row_group((mutator.next_u64() as usize) % meta.num_row_groups());
        if rg.num_columns() > 0 {
            let col_meta = rg.column((mutator.next_u64() as usize) % rg.num_columns());
            let (chunk_start, chunk_len) = col_meta.byte_range();
            let start = chunk_start as usize;
            let end = start.saturating_add(chunk_len as usize).min(base.len());
            if start < end {
                // Flip a bit in the page header / definition-level prefix.
                let mut header_flip = base.to_vec();
                let at = start + mutator.below((end - start).min(24));
                header_flip[at] ^= 1 << mutator.below(8);
                run_case("page_header_bitflip", header_flip);

                // Inject an oversized varint/length bomb into the page header or level stream.
                let bomb = BOUNDARY_INJECTIONS[mutator.below(BOUNDARY_INJECTIONS.len())];
                if start + bomb.len() <= end {
                    let mut bombed = base.to_vec();
                    let offset = start + mutator.below(end - start - bomb.len() + 1);
                    bombed[offset..offset + bomb.len()].copy_from_slice(bomb);
                    run_case("page_stream_length_bomb", bombed);
                }

                // Truncate mid-chunk.
                let cut = start + mutator.below(end - start);
                run_case("mid_chunk_truncation", base[..cut].to_vec());
            }

            // Corrupt `ColumnIndex` and `OffsetIndex` independently while keeping footer valid.
            if let Some(ci) = col_meta.column_index_range()
                && (ci.end as usize) <= base.len()
                && ci.start < ci.end
            {
                let mut mutated = base.to_vec();
                let at = ci.start as usize + mutator.below((ci.end - ci.start) as usize);
                mutated[at] ^= 0xa5;
                run_case("column_index_corrupt", mutated);
            }
            if let Some(oi) = col_meta.offset_index_range()
                && (oi.end as usize) <= base.len()
                && oi.start < oi.end
            {
                let mut mutated = base.to_vec();
                let at = oi.start as usize + mutator.below((oi.end - oi.start) as usize);
                mutated[at] ^= 0x5a;
                run_case("offset_index_corrupt", mutated);
            }

            // Corrupt Bloom filter header/bitset when present.
            if let Some(bf_off) = col_meta.bloom_filter_offset()
                && let Ok(bf_start) = usize::try_from(bf_off)
                && bf_start < base.len()
            {
                let mut mutated = base.to_vec();
                let span = col_meta
                    .bloom_filter_length()
                    .and_then(|n| usize::try_from(n).ok())
                    .unwrap_or(16)
                    .min(base.len() - bf_start)
                    .max(1);
                let at = bf_start + mutator.below(span);
                mutated[at] ^= 0xff;
                run_case("bloom_filter_corrupt", mutated);
            }
        }
    }

    // 2. Targeted Thrift FileMetaData footer corruption (preserving trailing [len][PAR1]).
    if base.len() >= 12
        && let Ok(tail_span) = footer_length(base, base.len() as u64, String::new)
    {
        let footer_start = base.len() - tail_span as usize;
        let footer_end = base.len() - 8;
        if footer_start < footer_end {
            let mut footer_flip = base.to_vec();
            let at = footer_start + mutator.below(footer_end - footer_start);
            footer_flip[at] ^= 1 << mutator.below(8);
            run_case("thrift_footer_bitflip", footer_flip);

            // Truncate inside the Thrift FileMetaData.
            let cut = footer_start + mutator.below(footer_end - footer_start);
            run_case("thrift_footer_truncation", base[..cut].to_vec());
        }
    }

    // 3. General `Mutator` bit-flips, boundary-word overwrites, splices, and truncations.
    for _ in 0..2 {
        let mut buf = base.to_vec();
        mutator.mutate(&mut buf, &corpus);
        run_case("general_mutator", buf);
    }

    count
}

fn check_no_internal_error<T>(res: exn::Result<T, IoError>) -> Option<T> {
    match res {
        Ok(val) => Some(val),
        Err(err) => {
            assert_ne!(
                err.code,
                ErrorCode::Internal,
                "corrupt Parquet triggered internal error: {err:?}"
            );
            None
        }
    }
}

fn probe_corrupt_parquet(bytes: Bytes) {
    // Path A: Direct synchronous `goose_parquet::ParquetReader`.
    if let Some(reader) = check_no_internal_error(ParquetReader::from_bytes(bytes.clone())) {
        let _ = check_no_internal_error(reader.read(&ParquetReadOptions {
            projection: None,
            filters: Vec::new(),
            runtime_filters: Vec::new(),
            batch_size: 17,
        }));
        if let Some(first) = reader.schema().fields.first() {
            let filter = match first.data_type {
                goose_ir::DataType::Int32 => Some(col(&first.name).eq(lit(0_i32))),
                goose_ir::DataType::Int64 => Some(col(&first.name).eq(lit(0_i64))),
                _ => None,
            };
            if let Some(expr) = filter {
                let _ = check_no_internal_error(reader.read(&ParquetReadOptions {
                    projection: Some(vec![0]),
                    filters: vec![expr],
                    runtime_filters: Vec::new(),
                    batch_size: 7,
                }));
            }
        }
    }

    // Path B: `goose_io::ParquetTableSource` planning, stats/endpoints, and morsel cursors.
    let Some(source) = check_no_internal_error(ParquetTableSource::from_bytes("corrupt", bytes))
    else {
        return;
    };
    for field in &source.schema().fields {
        let _ = source.column_stats(&field.name);
        let _ = check_no_internal_error(source.exact_column_endpoints(
            &field.name,
            &|| Ok(()),
            &mut |_| true,
        ));
    }
    if let Some((morsels, _)) =
        check_no_internal_error(source.plan_morsels(ScanPlanRequest::new(None, &[], 32)))
    {
        for morsel in morsels.iter().take(MAX_CORRUPT_MORSELS) {
            let _ = check_no_internal_error(source.read_morsel(morsel, 16));
        }
    }
}
