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
use goose_io::goose_format::file::GooseFileView;
use goose_io::goose_format::file::GooseFileWriter;
use goose_io::goose_format::paged::PageIndex;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::fuzz;
use goose_test_utils::fuzz::goose_file::Depth;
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
