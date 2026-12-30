# Fuzz targets

Coverage-guided fuzz targets for the boundaries where GooseDB decodes or parses untrusted input.

| Target | Boundary |
| --- | --- |
| `fuzz_variant` | `Variant` binary decoding and `validate_deep`, `Variant` JSON parsing, and path parsing |
| `fuzz_goose_v2` | Native `.goose` files: superblock slots, catalog, stripes, page indexes, pages, and statistics |
| `fuzz_wire_codec` | Distributed RPC messages, row vector chunks, and plan, expression, schema, scalar, type, sink, partitioning, and profile codecs |
| `fuzz_http_parser` | HTTP request framing, header parsing, and pipelining in the coordinator's request reader |
| `fuzz_sql_parser` | SQL statement splitting, lexing, parsing, and binding |
| `fuzz_arrow_ffi` | Arrow C Data Interface import of malformed schema and array descriptors |

Every target must return normally: malformed input should produce a typed error. A panic, a
hang, or a failed invariant is a bug. Values that decode must re-encode to a stable form
(`fuzz_wire_codec`), JSON that parses must render and parse back to an equal value
(`fuzz_variant`), and so on; see each entry point for its checks.

## Seeded smoke runs

Each target calls a `fuzz_once` function: the HTTP target calls
[`goose_control::fuzzing`](../crates/goose-control/src/fuzzing.rs), which feeds the server's
request reader from memory, and the others call
[`goose_test_utils::fuzz`](../crates/goose-test-utils/src/fuzz.rs). The workspace tests replay
each target's seed corpus and a fixed set of deterministic mutations, so `cargo test` covers them
without a fuzzing toolchain:

```sh
cargo test -p goose-test-utils --test fuzz_smoke
cargo test -p goose-control --test unit fuzzing
# A different mutation stream, or more cases per target:
GOOSE_FUZZ_SMOKE_SEED=7 GOOSE_FUZZ_SMOKE_CASES=20000 cargo test --release -p goose-test-utils --test fuzz_smoke
```

A failing smoke case reports the zero-based case number, user seed, derived seed and exact
input bytes in hex. Set `GOOSE_FUZZ_SMOKE_SEED` to the decimal **user seed** to repeat the
stream. The runner XORs that seed with the target ID. Corpus entries run first and do not
count toward `GOOSE_FUZZ_SMOKE_CASES`. Both settings also apply to HTTP.

To replay just the bytes, substitute the reported hex and target in this example.

```sh
cd fuzz
python3 -c 'import sys; sys.stdout.buffer.write(bytes.fromhex("010203"))' > case.bin
cargo +nightly fuzz run fuzz_variant case.bin
```

Almost every byte of a `.goose` file is covered by a CRC32. `fuzz_goose_v2` therefore treats an
input that starts with the file magic as a whole file, read both as is and after
`goose_io::goose_db::reseal_checksums` recomputes its checksums. Any other input is a list of
5-byte edits (a little-endian `u32` position and an XOR mask) applied to a valid seed file, which
is re-sealed and read. Each image is read through the local-file reader and through the
object-store reader, which finds the committed root from the file tail, and each table is also
scanned with a projection and a pushed-down filter. The smoke test asserts that at least 30% of
cases reach morsel and page decoding.

## Coverage-guided fuzzing

This directory is a separate Cargo workspace, so the engine workspace never builds it. It
requires a nightly toolchain and [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz):

```sh
cargo install cargo-fuzz
cd fuzz
cargo +nightly fuzz list
cargo +nightly fuzz run fuzz_variant -- -max_total_time=300
```

Seed corpora give the structured targets a head start. Write them once, then pass the target's
directory to `cargo fuzz run`:

```sh
GOOSE_FUZZ_CORPUS_DIR="$PWD/fuzz/corpus" cargo test -p goose-test-utils --test fuzz_smoke \
  write_seed_corpora
cd fuzz && cargo +nightly fuzz run fuzz_wire_codec corpus/fuzz_wire_codec
```

Without `GOOSE_FUZZ_CORPUS_DIR`, `write_seed_corpora` only checks that every corpus is non-empty.
CI checks that the targets build with `cargo check --locked --manifest-path fuzz/Cargo.toml --bins`;
update `fuzz/Cargo.lock` together with the workspace lockfile.

`cargo fuzz` stores crashing inputs under `artifacts/<target>/`. Reproduce one with
`cargo +nightly fuzz run <target> <artifact>`. Add a regression test for the fix next to the
code it changes.

`fuzz_goose_v2` writes each input to a temporary file, so it runs more slowly than the in-memory
targets.
