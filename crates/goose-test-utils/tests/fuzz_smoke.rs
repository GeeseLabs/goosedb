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

//! Seeded smoke runs of every fuzz entry point in `goose_test_utils::fuzz`.
//!
//! Each test replays the target's seed corpus and a fixed number of deterministic mutations.
//! Set `GOOSE_FUZZ_SMOKE_SEED` to explore another mutation stream and `GOOSE_FUZZ_SMOKE_CASES`
//! to override the per-target case count; a failure prints the case number and input bytes.

use goose_io::GooseWriteOptions;
use goose_io::arrow_ipc::decode_batches_from_arrow_ipc;
use goose_io::arrow_ipc::encode_batches_to_arrow_ipc;
use goose_io::goose_format::file::GooseFileView;
use goose_io::goose_format::file::GooseFileWriter;
use goose_io::goose_format::paged::PageIndex;
use goose_io::iceberg::decode_deletion_vector_v1;
use goose_io::iceberg::encode_deletion_vector_v1;
use goose_io::parquet_decoder::test_utils::thrift_scan::FastPageScanner;
use goose_io::parquet_decoder::test_utils::thrift_scan::crc32_ieee;
use goose_io::test_utils::parquet_reader::decode_parquet_footer_metadata;
use goose_io::test_utils::parquet_reader::footer_length;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::VariantValue;
use goose_test_utils::fixtures::row_batch;
use goose_test_utils::fuzz;
use goose_test_utils::fuzz::goose_file::Depth;
use goose_vector::AlignedSlab;
use goose_vector::GooseFrame;
use goose_vector::RowVector;
use goose_vector::Vector;

fn setting(key: &str, default: u64) -> u64 {
    GlobalContext::global().env_var(key).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer"))
    })
}

fn settings(target: u64, default_cases: u64) -> (u64, usize) {
    let seed = setting("GOOSE_FUZZ_SMOKE_SEED", 0x600D_F00D) ^ target;
    let cases = setting("GOOSE_FUZZ_SMOKE_CASES", default_cases);
    (seed, cases as usize)
}

fn run(target: u64, default_cases: u64, corpus: &[Vec<u8>], fuzz_once: impl FnMut(&[u8])) {
    let (seed, cases) = settings(target, default_cases);
    fuzz::smoke(seed, cases, corpus, fuzz_once);
}

#[test]
fn iceberg_v3_survives_mutations() {
    let (seed, cases) = settings(6, 100);
    fuzz::iceberg_parquet::iceberg_v3(seed, cases);
}

#[test]
fn parquet_page_indexes_survive_mutations() {
    let (seed, cases) = settings(7, 200);
    fuzz::iceberg_parquet::parquet_page_indexes(seed, cases);
}

#[test]
fn parquet_layout_pushdown_and_pruning_differential() {
    let (seed, cases) = settings(8, 150);
    let report = fuzz::iceberg_parquet::parquet_layout_differential(seed, cases);
    println!(
        "swept {} Parquet layouts, {} differential queries, {} structure-aware mutations",
        report.files, report.queries, report.mutations
    );
    assert_eq!(report.files, cases);
    assert!(report.queries >= cases * 4);
}

#[test]
fn variant_decoding_survives_mutations() {
    run(1, 2000, &fuzz::variant::corpus(), fuzz::variant::fuzz_once);
}

#[test]
fn goose_page_resealing_reaches_sub_block_decoder() {
    let schema = Schema::new(vec![Field::new("blob", DataType::Binary, false)]);
    let values = [0, 1].map(|byte| ScalarValue::Binary(vec![byte; 600_000]));
    let column = Vector::from_scalars(&DataType::Binary, &values).unwrap();
    let batch = RowVector::new(schema.into(), vec![column]).unwrap();
    let options = GooseWriteOptions {
        compression: Some("none".into()),
        ..Default::default()
    };
    let mut writer = GooseFileWriter::new_stream(
        Vec::new(),
        &batch.schema,
        options,
        vec![],
        Default::default(),
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let (mut bytes, _) = writer.finish().unwrap();
    let view = GooseFileView::open_bytes(&bytes).unwrap();
    let chunk = view
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .paged_meta()
        .unwrap();
    let start = chunk.page_index.offset as usize;
    let index = PageIndex::decode(
        &bytes[start..start + chunk.page_index.compressed_len as usize],
        chunk.page_count,
        chunk.data_len,
    )
    .unwrap();
    let page = &index.pages[0];
    assert_eq!(page.sub_blocks().len(), 2);
    // A payload edit needs both the page and the second sub-block CRC repaired.
    bytes[(chunk.data_offset + chunk.data_len) as usize - 1] ^= 1;
    assert_eq!(fuzz::goose_file::decode_depth(&bytes), Depth::Scanned);
    // Invalid PGI1 magic still permits planning, but no morsel can decode.
    bytes[start] ^= 1;
    assert_eq!(fuzz::goose_file::decode_depth(&bytes), Depth::Opened);
}

#[test]
fn goose_file_decoding_survives_mutations() {
    let (mut cases, mut scanned) = (0usize, 0usize);
    run(2, 600, &fuzz::goose_file::corpus(), |input| {
        cases += 1;
        if fuzz::goose_file::decode_depth(input) == Depth::Scanned {
            scanned += 1;
        }
    });
    println!("{scanned} of {cases} goose file cases reached morsel and page decoding");
    // Re-sealed checksums must let most edits reach page decoding instead of stopping at a CRC.
    assert!(
        scanned * 10 >= cases * 3,
        "only {scanned} of {cases} cases reached morsel and page decoding"
    );
}

#[test]
fn wire_seeds_decode_and_cover_every_selector() {
    let mut covered = [false; fuzz::wire::DECODERS as usize];
    for seed in fuzz::wire::corpus() {
        fuzz::wire::check_round_trip(&seed)
            .unwrap_or_else(|err| panic!("wire selector {}: {err}", seed[0]));
        covered[usize::from(seed[0])] = true;
    }
    assert!(covered.into_iter().all(|seen| seen), "{covered:?}");
}

#[test]
fn sql_seeds_parse_and_bind_in_isolated_catalogs() {
    for seed in fuzz::sql::corpus() {
        let sql = std::str::from_utf8(&seed).unwrap();
        let ranges = goose_sql::split_sql_statement_ranges(sql);
        assert!(!ranges.is_empty(), "{sql}");
        for range in ranges {
            goose_sql::validate_sql_syntax(&sql[range])
                .unwrap_or_else(|err| panic!("{sql}: {err}"));
        }
        fuzz::sql::bind_script(sql).unwrap_or_else(|err| panic!("{sql}: {err}"));
    }
    for name in ["n", "w"] {
        assert!(fuzz::sql::bind_script(&format!("SELECT * FROM {name}")).is_err());
    }
}

#[test]
fn wire_codecs_survive_mutations() {
    run(3, 1500, &fuzz::wire::corpus(), fuzz::wire::fuzz_once);
}

#[test]
fn sql_front_end_survives_mutations() {
    run(4, 1000, &fuzz::sql::corpus(), fuzz::sql::fuzz_once);
}

#[test]
fn arrow_ffi_multibyte_formats() {
    // Input::text maps 0 to é and printable choices to space + choice.
    for format in ["tsé", "té:", "éé"] {
        let mut input = vec![1, 6, 1, 2, 4, 0, 2, 1, 0, 0, format.len() as u8];
        input.extend(
            format
                .chars()
                .map(|c| if c == 'é' { 0 } else { c as u8 - b' ' }),
        );
        input.push(1); // Keep the generated child format instead of a dictionary index.
        fuzz::arrow_ffi::fuzz_once(&input);
    }
}

#[test]
fn arrow_ffi_root_validity_widens_required_child() {
    // Required struct and int8 child. Slice rows 1 and 2 from [valid, null, valid].
    for null_count in [2, 3] {
        // Generator choices for unknown and one null.
        fuzz::arrow_ffi::fuzz_once(&[
            1, 6, 1, 2, 4, 0, 2, 1, 0, // root schema, one child
            1, 2, 1, 2, 4, 0, 2, // child schema
            2, 3, null_count, 1, 0b101, // root array
            3, 0, 0, 0, 7, 8, 9, 3, 1, 1, // child array
            3, 1, 1, 1, // intact root buffers and children
        ]);
    }
}

#[test]
fn arrow_c_import_survives_mutations() {
    run(
        5,
        2000,
        &fuzz::arrow_ffi::corpus(),
        fuzz::arrow_ffi::fuzz_once,
    );
}

/// Writes each target's seed corpus to `$GOOSE_FUZZ_CORPUS_DIR/<target>/` for `cargo fuzz`, and
/// otherwise checks that every corpus is non-empty.
#[test]
fn write_seed_corpora() {
    let corpora = [
        ("fuzz_variant", fuzz::variant::corpus()),
        ("fuzz_goose_v2", fuzz::goose_file::corpus()),
        ("fuzz_wire_codec", fuzz::wire::corpus()),
        ("fuzz_sql_parser", fuzz::sql::corpus()),
        ("fuzz_arrow_ffi", fuzz::arrow_ffi::corpus()),
        ("fuzz_http_parser", http_seed_requests()),
    ];
    assert!(corpora.iter().all(|(_, corpus)| !corpus.is_empty()));
    let Some(dir) = GlobalContext::global().env_var("GOOSE_FUZZ_CORPUS_DIR") else {
        return;
    };
    for (target, corpus) in corpora {
        let target_dir = std::path::Path::new(&dir).join(target);
        std::fs::create_dir_all(&target_dir).unwrap();
        for (index, input) in corpus.iter().enumerate() {
            std::fs::write(target_dir.join(format!("seed-{index:03}")), input).unwrap();
        }
    }
}

/// Well-formed requests for `fuzz_http_parser`. The parser lives in goose-control, which this
/// crate does not depend on; its seeded run is `goose_control::fuzzing`'s unit test.
fn http_seed_requests() -> Vec<Vec<u8>> {
    [
        "GET /api/v1/jobs?limit=5&q=%41+b HTTP/1.1\r\nHost: localhost:8080\r\n\r\n",
        "POST /api/v1/jobs HTTP/1.1\r\nHost: [::1]:9000\r\nAuthorization: Bearer t\r\nContent-Length: 11\r\n\r\n{\"sql\":\"1\"}",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
        "POST /api/v1/uploads HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
        "PUT /a%2Fb HTTP/1.0\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
        "DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\nok",
    ]
    .iter()
    .map(|request| request.as_bytes().to_vec())
    .collect()
}

fn sweep(seed: &[u8], at: usize, bomb: &[u8], decode: impl Fn(&[u8]) -> bool) {
    assert!(decode(seed), "invalid seed {seed:02x?}");
    let mut corrupt = seed.to_vec();
    corrupt[at..at + bomb.len()].copy_from_slice(bomb);
    assert!(
        !decode(&corrupt),
        "accepted oversized length at {at}: {corrupt:02x?}"
    );
    fuzz::malformed(seed, setting("GOOSE_FUZZ_SCALE", 1) as usize, decode);
}

#[test]
fn malformed_variant_and_puffin_vectors() {
    let variant = |data: &[u8]| VariantValue::from_bytes(data).is_ok();
    for seed in fuzz::variant::corpus() {
        fuzz::malformed(&seed, setting("GOOSE_FUZZ_SCALE", 1) as usize, variant);
    }
    sweep(
        VariantValue::binary(b"abc").unwrap().as_bytes(),
        0,
        &[255; 4],
        variant,
    );

    let dv = encode_deletion_vector_v1(&[0, 65536, 1 << 32]).unwrap();
    sweep(&dv, 0, &[255; 4], |data| {
        decode_deletion_vector_v1(data).is_ok()
    });
    // Recompute the envelope CRC to reach Roaring's bucket and container lengths.
    sweep(&dv, 8, &[255; 8], |data| {
        let mut blob = data.to_vec();
        if blob.len() >= 20 {
            let end = blob.len() - 4;
            let crc = crc32_ieee(&blob[4..end]);
            blob[end..].copy_from_slice(&crc.to_be_bytes());
        }
        decode_deletion_vector_v1(&blob).is_ok()
    });
}

#[test]
fn malformed_parquet_footer_and_page() {
    // Compact Thrift FileMetaData with a required INT32 leaf and no row groups.
    let mut file = b"PAR1\x15\x02\x19\x2c\x48\x01r\x15\x02\x00\x15\x02\x25\x00\x18\x01x\x00\x16\x00\x19\x0c\x00".to_vec();
    let trailer = file.len();
    file.extend_from_slice(&((trailer - 4) as u32).to_le_bytes());
    file.extend_from_slice(b"PAR1");
    sweep(&file, trailer, &[255; 4], |data| {
        let len = data.len() as u64;
        footer_length(data, len, String::new).is_ok()
            && decode_parquet_footer_metadata(data.to_vec().into(), 0, len).is_ok()
    });
    // V1 PLAIN data page. Field 3 is the zigzag-encoded compressed size.
    let page = [
        0x15, 0, 0x15, 8, 0x15, 8, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0, 42, 0, 0, 0,
    ];
    sweep(&page, 5, &[0xfe, 0xff, 0xff, 0xff, 0x0f], |data| {
        matches!(FastPageScanner::new(data).next_page(), Ok(Some(_)))
    });
}

#[test]
fn malformed_ipc_and_spill_frames() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(7), ScalarValue::Null(DataType::Int64)],
            vec![
                ScalarValue::Utf8("hello".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
        ],
    );
    let spill = GooseFrame::encode_batch(&batch);
    sweep(&spill, 16, &[255; 4], |data| {
        GooseFrame::mount_slab(AlignedSlab::from_slice(data)).is_ok()
    });
    sweep(&spill, 16, &[255; 4], |data| {
        GooseFrame::mount_slab_trusted(AlignedSlab::from_slice(data)).is_ok()
    });
    let ipc = encode_batches_to_arrow_ipc(&schema, &[batch]).unwrap();
    sweep(&ipc, 4, &i32::MAX.to_le_bytes(), |data| {
        decode_batches_from_arrow_ipc(data).is_ok()
    });
}
