# Length-only scan projections (`.goose` `GLN1` length regions)

Date: 2026-12-30

## What changed

- `.goose` variable-width (`Utf8` / `Binary`) column chunks write a per-chunk `GLN1` length region before the page data; the footer `StripeBatch.extensions["goose.length_spans"]` maps chunk index to its `BlockSpan`. The layout is additive and ignored by older readers.
- `LengthPushdown` rewrites `LENGTH(Utf8)`, `LENGTH(Binary)`, `OCTET_LENGTH`, and `Utf8 = ''` / `Utf8 <> ''` predicates into virtual `Int32` length projections when the raw column is not otherwise needed. Scans read only the length region for those columns and fall back to decoding the raw column for files without length regions.
- `bytes_scanned` and `EXPLAIN` show the raw column removed from `projection` and `lengths=[URL:Char]` added.

## ClickBench (hits.goose, 99,997,497 rows, 8 threads)

Dataset regenerated with the new writer:

- Old `hits.goose`: 12,195,208,338 bytes
- New `hits.goose`: 13,742,037,212 bytes (+1,546,828,874 B, +12.7%; all variable-width chunks carry length regions; URL's char-length stream is ~109 MB)

### Q27 (`AVG(LENGTH(URL)) WHERE URL <> ''`)

| Metric | Baseline | New |
| --- | ---: | ---: |
| Warm median time | 3,086–3,099 ms | **322.9 ms** (3 runs: 322.9 / 321.1 / 323.6; cold 339.6) |
| `bytes_scanned` | 1,454,291,261 B | **199,206,637 B** (-86.3%) |
| Output | 25 rows | byte-identical |

### Q28 (`REGEXP_REPLACE(Referer, ...)` + `AVG(LENGTH(Referer))`)

Referer is still needed for the regex, so length pushdown intentionally does not apply.

| Metric | Baseline | New |
| --- | ---: | ---: |
| Time | 15,630 ms | 15,752 ms (+0.8%, noise) |
| Output | — | byte-identical |

### ClickBench regression sweep

- 36 of 43 queries are runnable on the current `hits.goose` schema; Q37–Q43 (1-based) fail identically on baseline and new with `Cannot compare UInt16 and Utf8` because `EventDate` is stored as `UInt16`.
- All runnable queries produce identical output modulo queries whose `ORDER BY` has ties or is absent (Q17, Q21, Q24, Q30, Q31, Q32; repeated runs alternate hashes on both binaries).
- No unexpected slowdowns: ratios are within noise (Q11 1.21 on a 320–390 ms query, Q33 1.09, tiny queries 1.1–1.2× at 10–17 ms). Q30/Q31 additionally improve ~20–30% because `SearchPhrase <> ''` is pushed to a length predicate.

## TPC-H SF10 (`.goose`, 8 threads)

All 22 queries produce identical results. Timings are within ±7% run-to-run noise (e.g. Q01 264→275 ms, Q05 322→345 ms, Q09 505→476 ms, Q10 396→353 ms); no systematic regression.

## TPC-H SF100 (`.goose`, 8 threads, 2026-12-31)

Dataset: existing standard TPC-H SF100 Parquet (`/DATA/disk1/jaysonhuang/tpch/sf100/parquet`, verified row counts: lineitem 600,037,902 rows) converted to `.goose` at `/DATA/disk1/jaysonhuang/projects/db/tpch-sf100/` (~27 GB). Both binaries read the same new-format files; page cache was warmed before the run. Baseline (`/tmp/goose-baseline`) and new (`/tmp/goose-length-only`, branch HEAD `2870cf2f`) ran 3 interleaved rounds per query; values below are medians.

| Query | Baseline (ms) | New (ms) | Change |
| --- | ---: | ---: | ---: |
| Q01 | 2576.5 | 2467.6 | -4.2% |
| Q02 | 258.7 | 253.4 | -2.0% |
| Q03 | 1732.1 | 1698.7 | -1.9% |
| Q04 | 1734.1 | 1716.4 | -1.0% |
| Q05 | 3378.1 | 3224.0 | -4.6% |
| Q06 | 680.4 | 687.9 | +1.1% |
| Q07 | 2380.7 | 2368.2 | -0.5% |
| Q08 | 1865.8 | 1843.2 | -1.2% |
| Q09 | 5518.5 | 5580.8 | +1.1% |
| Q10 | 3658.1 | 3617.1 | -1.1% |
| Q11 | 185.1 | 186.8 | +1.0% |
| Q12 | 1775.1 | 1758.1 | -1.0% |
| Q13 | 3701.4 | 3787.1 | +2.3% |
| Q14 | 1016.3 | 1058.4 | +4.1% |
| Q15 | 833.5 | 835.2 | +0.2% |
| Q16 | 835.6 | 815.9 | -2.4% |
| Q17 | 1283.5 | 1270.0 | -1.1% |
| Q18 | 5709.6 | 5718.2 | +0.2% |
| Q19 | 1273.0 | 1258.8 | -1.1% |
| Q20 | 1553.7 | 1519.9 | -2.2% |
| Q21 | 5124.5 | 5143.2 | +0.4% |
| Q22 | 623.6 | 621.4 | -0.4% |

- Sum of per-query medians: 47.698 s -> 47.430 s (**-0.6%**; geometric mean ratio 0.9933)
- Sum of per-query minimums: 47.176 s -> 46.631 s (**-1.2%**)
- Per-query ratio range: 0.954–1.041 (normal run-to-run noise; Q14's +4.1% is ~42 ms)
- Output: all 22 queries byte-identical between baseline and new
- Raw results: `/tmp/tpch100-compare.json`, log `/tmp/tpch100-compare.log`

## Tests run

- `cargo test -p goose-format --test unit lengths`
- `cargo test -p goose-io --test unit goose_db::length_only`
- `cargo test -p goose-exec --test it scan_length_projection`
- `cargo test -p goose-optimizer` (includes new `length_pushdown` unit tests)
- End-to-end SQL against old and new `.goose` files (UTF-8, NULL, empty strings, fallback, pure length-only scans)
