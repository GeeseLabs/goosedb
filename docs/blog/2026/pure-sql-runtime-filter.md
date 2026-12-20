---
title: "Zero C++ changed: building a three-tier cross-stage runtime filter in pure SQL on duckdb-scales-zero"
date: 2026-12-14
order: 10
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 min read"
tags: [distributed, execution, benchmarks, sql]
summary: "Running 1 TB TPC-H across 16 AWS Graviton4 nodes on unmodified DuckDB 2.0.1: combining RETURN_STATS min/max, SEMI JOIN hijacking, and a pure-SQL 64-bit blocked Bloom filter (with saturation cutoffs and AQE broadcast) cuts S3 shuffle by 67.4% (833.6 → 271.9 GiB, matching native GooseDB S3 shuffle) and drops peak RSS 42.1%—yet total wall time stays 1.84× slower."
translation: /zh/blog/2026/pure-sql-runtime-filter
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Building our own clone: duckdb-scales-zero in pure Python and stock DuckDB 2.0.1"
  link: /blog/2026/duckdb-scales-zero
next:
  text: "Subtraction is harder than addition: shrinking our query compiler stack"
  link: /blog/2026/compiler-subtraction
---

We ran 1 TB TPC-H across 16 AWS machines on an unmodified DuckDB 2.0.1—not a single line of C++ touched. Across all 22 queries, the cluster dumped 833.6 GiB of intermediate Parquet files into S3; Q17 alone wrote 103.6 GiB to object storage just so the next stage could throw 99.8% of those rows away. So we built a three-tier cross-stage runtime filter entirely in pure SQL—using bit shifts, `bit_or()`, and `SEMI JOIN`—which cut total S3 shuffle volume by 67.4% (saving 561.7 GiB per run) and dropped peak worker memory by 42.1%. **The real twist comes at the end: even after bringing S3 shuffle down below a native distributed engine, total wall time was still 1.84× slower.**

Every experiment ran on our open-source clone of the DuckDB Scales design, [duckdb-scales-zero](https://github.com/leiysky/duckdb-scales-zero), with zero engine patches. If you've ever wondered how far you can push a stateless "split SQL and pass Parquet through S3" architecture with pure SQL tricks—and where it finally hits a physical wall—here is the full breakdown and the 1 TB numbers.

## Why splitting SQL over S3 Parquet floods object storage

Inside a single process, DuckDB already has a solid runtime filter. Once the build side of a join finishes building its hash table, DuckDB pushes key ranges or small key sets down into the probe scan so non-matching rows are dropped right off disk. The moment you slice one query into independent stages that only talk through Parquet files on S3, that mechanism stops dead at the first `COPY ... TO 's3://...'`.

Each stage runs inside its own isolated DuckDB process. The stage scanning `lineitem` has no idea that the stage scanning `part` next door just threw away 99.9% of the rows. It obediently hash-partitions 6 billion rows by join key, encodes them as Snappy Parquet, and uploads them to S3—only for the downstream join stage to pull everything back and discard almost all of it.

On 16 `i8g.2xlarge` nodes (128 vCPU / 1 TiB RAM, cold-reading 231 GiB of SF1000 Parquet from S3 Standard), that blind data movement shows up right away. All 22 queries took 879.24 s and wrote 833.62 GiB of intermediate files to S3. Worse, the traffic is heavily skewed toward five join-heavy queries (Q05, Q09, Q17, Q18, and Q21): those five alone wrote 482.76 GiB—57.9% of the entire benchmark—and burned 388.37 s.

For what it's worth, pushing filter logic up into SQL to preserve a pure SQL-slicing design isn't even our invention. Google's BigQuery team described doing something very similar in their PVLDB 2021 paper, *Big Metadata: When Metadata is Big Data*, evaluating Bloom filters in the SQL layer rather than breaking the boundary between stateless workers and storage. So we decided to take that idea all the way and see if pure SQL on stock DuckDB can make cross-stage runtime filtering practical at 1 TB.

<DdzRfArchWidget lang="en">
  Three-tier pure-SQL runtime filter and AQE flow, plus Tier 2's 64-bit blocked Bloom bit layout.
</DdzRfArchWidget>

## Tier 0: Free min/max pushdown from `RETURN_STATS`

The laziest idea is always worth testing first: if we don't want any extra S3 reads, can we grab the build side's key range for free?

Turns out we can. First, flip the stage scheduler so the build stage finishes before the probe stage starts. DuckDB's `COPY (...) TO ... (FORMAT parquet, RETURN_STATS)` hands back per-column `min`, `max`, `num_values`, and `null_count` as soon as each file finishes writing—zero extra S3 requests. The coordinator simply merges those task stats across the build stage and gets two things right away.

If the build side produced zero non-null rows, the probe stage skips S3 completely and returns an empty result. Otherwise, for ordered types with exact, NaN-free Parquet stats (integers, `DECIMAL`, `DATE`, and `TIMESTAMP`, checking that both `min_is_exact` and `max_is_exact` are true), we wrap the innermost probe query in `WHERE k IS NOT NULL AND k >= global_min AND k <= global_max`. DuckDB pushes those predicates all the way down into `read_parquet` row-group pruning.

It sounds like a free lunch. Then we ran it by itself on our five heaviest shuffle queries at 1 TB, and reality arrived immediately: total time across the five queries moved from 388.37 s to 386.01 s (down 0.6%), and S3 shuffle moved from 482.76 GiB to 482.40 GiB (down 0.1%).

The reason is simple. TPC-H surrogate keys are evenly distributed integers. Filtering `part` by `p_brand = 'Brand#23'` or filtering `orders` by date still leaves matching keys spread across almost the entire `[1, N]` range, so Parquet row-group stats can't skip anything. Even worse, forcing build-before-probe turned parallel branches sequential: on Q09, min/max cut 0 MiB of shuffle (155,957 vs. 155,958 MiB) while making the query 9.42 s slower (101.72 s to 111.14 s).

Free stats weren't going to save us. Time to dig deeper.

## Tier 1: Hijacking DuckDB's own filter with a `SEMI JOIN`

If min/max bounds can't prune uniform keys, what about build sides that are actually small once filtered? Why build a lossy approximation at all when DuckDB already ships a fast vectorized hash semi-join in C++?

Take Q17. After filtering `part` by brand and container, 200 million rows shrink down to 199,303 rows—just 1.06 MiB. When DuckDB executes a `SEMI JOIN` against a small relation, its internal optimizer builds a hash table and pushes dynamic filters straight down into `read_parquet`. We can't edit DuckDB's C++ code, but we can hand it a tiny single-column Parquet file and borrow its internal filter through SQL.

Whenever a committed build stage has at most 2 million rows, and its output is split across more than 8 bucket files, the coordinator compacts and deduplicates just the join key into one small file:

```sql
COPY (
  SELECT DISTINCT "partkey" AS __dd_rfk0
  FROM read_parquet([...])
  WHERE "partkey" IS NOT NULL
) TO 'rf_keys_0.parquet' (FORMAT parquet, COMPRESSION SNAPPY);
```

On Q17, that compaction took 0.55 s and produced a single 1.04 MiB Parquet file. Every probe worker then gets its SQL wrapped with one outer join:

```sql
SELECT p.*
FROM ( /* original probe SQL with Tier 0 NOT NULL / min-max inside */ ) AS p
SEMI JOIN (
  SELECT __dd_rfk0 FROM read_parquet('s3://.../rf_keys_0.parquet')
) AS r
ON p."l_partkey" = r.__dd_rfk0;
```

Zero false positives, zero bitmaps, zero C++ changes. Each probe worker pulls that 1.04 MiB key file, and DuckDB's own C++ semi-join filters 6 billion rows of `lineitem` right during the S3 scan. Q17's S3 shuffle collapsed from 103.6 GiB (106,042 MiB) down to 0.15 GiB (153 MiB)—a 99.86% (693×) cut—and wall time dropped from 74.23 s to 29.42 s (2.52× faster).

## Tier 2: A 64-bit blocked Bloom filter in pure SQL, and the saturation cliff

Borrowing `SEMI JOIN` works wonders up to a couple million rows. Once you hit Q05, Q08, Q09, or Q03—where build sides hold tens or hundreds of millions of rows—compacting all those raw keys and broadcasting them to 16 workers just turns the filter itself into another giant shuffle.

That's where you reach for a probabilistic filter: a *64-bit word blocked Bloom filter* built completely in SQL.

The trick is not to store one row per bit—Parquet would choke on hundreds of millions of rows. Instead, pack 64 bits into each `UBIGINT` word using DuckDB's built-in `hash()`, bit shifts, and `bit_or()`. For any single or composite join key `h = hash(k1, k2, ...)`, the low 12 bits split into two 6-bit offsets that set two bits inside one 64-bit word, while the bits above position 12 select the word index `w`:

```sql
-- Build worker: compute local Bloom while stage output files are still hot on local NVMe (zero extra S3 reads)
COPY (
  SELECT
    CAST((__h >> 12) & 4194303 AS UINTEGER) AS w,
    bit_or(
      (CAST(1 AS UBIGINT) << (__h & 63))
      | (CAST(1 AS UBIGINT) << ((__h >> 6) & 63))
    ) AS bits
  FROM (
    SELECT hash("key_col") AS __h
    FROM read_parquet([...])
    WHERE "key_col" IS NOT NULL
  )
  GROUP BY 1
  ORDER BY 1
) TO 'rf_bloom_0.parquet' (FORMAT parquet, COMPRESSION SNAPPY);
```

At 1 TB scale, we pick `W = 4,194,304` words (2²² words × 64 bits = 268.4 million bits, or 32 MiB raw; stored as `(w UINTEGER, bits UBIGINT)` Snappy Parquet, it lands around 35.5–48.0 MiB). Each of the 16 build workers builds its local Bloom from files still sitting on local NVMe before uploading them. The coordinator then OR-merges those 16 small files in 0.8–2.2 s with `SELECT w, bit_or(bits) AS bits FROM ... GROUP BY 1 ORDER BY 1`.

On the probe side, filtering is just an inner join against that small Parquet table plus a bitmask check:

```sql
SELECT bp.*
FROM (
  SELECT
    bh.*,
    CAST((__h >> 12) & 4194303 AS UINTEGER) AS __rfw,
    ((CAST(1 AS UBIGINT) << (__h & 63))
      | (CAST(1 AS UBIGINT) << ((__h >> 6) & 63))) AS __rfm
  FROM (
    SELECT bs.*, hash(bs."probe_key") AS __h
    FROM ( /* original probe SQL */ ) AS bs
  ) AS bh
) AS bp
JOIN read_parquet('s3://.../rf_bloom_0.parquet') AS rf
  ON rf.w = bp.__rfw
WHERE (rf.bits & bp.__rfm) = bp.__rfm;
```

When it hits its sweet spot, the effect is dramatic. On Q05, three Bloom edges cut S3 shuffle from 79.2 GiB to 9.9 GiB (-87.5%); on Q09, from 152.3 GiB to 41.1 GiB (-73.0%). Running Tier 0 plus pure-SQL Bloom alone slashed the Top-5 shuffle total from 482.76 GiB down to 140.25 GiB (-70.9%, saving 342.5 GiB) and cut wall time from 388.37 s to 270.52 s.

Then the ablation run handed us a sharp slap in the face.

With `m = 64 W` total bits (268.4 million bits) and 2 bits set per key, inserting `n` distinct keys fills roughly `fill ≈ 1 - exp(-2n / m)` of the bitmap, giving a 2-bit probe false-positive rate of `fp_rate ≈ fill²`. Once `n` climbs into the hundreds of millions or billions, the bitmap fills to all ones.

In the Bloom-only ablation without a cutoff, that happened in plain sight:
- Q18 stage 0 emitted 1.50 billion rows, producing a measured `fill = 1.0000` and `fp_rate = 1.0000`;
- Q21 stage 0 emitted 3.79 billion rows, producing `fill = 1.0000` and `fp_rate = 0.9999`;
- Q09 stage 7 emitted 326 million rows, producing `fill = 0.8854` and `fp_rate = 0.7839`.

An all-ones Bloom filter drops zero rows, yet it still forced the cluster to spend 3.2–3.6 s building, uploading, and merging useless bitmaps, and then forced probe workers to hash and join billions of rows against a mask that always returned true. As a result, **Q21 actually ran slower with Bloom than with no filter at all** (91.94 s vs. 90.80 s baseline, peak RSS stuck at 13.46 GiB). On Q09, probing that 78.4% false-positive filter saved only 1.36 GiB (43,455 vs. 42,063 MiB) while costing 3.33 s of extra wall time.

Those numbers pointed straight to two saturation circuit breakers—plus one easy bonus.

First, on the worker side: if a build task's row count implies the whole stage exceeds `128 × W` rows (~537 million rows at `W = 4M`, where `2n / m > 4` and fill is guaranteed above 98%), skip building the local Bloom completely (dropping Q18 and Q21 stage 0 from over 3 seconds to 0.1 ms). Second, on the coordinator side: right after merging the global Bloom, run `SELECT count(*), avg(bit_count(bits)) / 64.0` to compute the exact `fill = (cnt / W) × (avg_bits / 64)` and `fp_rate = fill²`; if `fp_rate > 0.65`, throw the Bloom away and fall back to Tier 0 (catching Q09 stage 7 cleanly).

The bonus is real post-stage AQE broadcast. Since the coordinator already waited for the build stage and knows its exact committed Parquet byte size, whenever a safe join edge comes out at 8 MiB or less (like Q17 at 1.06 MiB, Q18 at 1.53 MiB, or Q21 at 4.62 MiB), the coordinator promotes that build side to broadcast and switches the probe stage from 16-way hash repartitioning to `keep`. That avoids a full hash shuffle and cuts downstream per-task hash-table memory nearly in half.

<DdzRfAblationWidget lang="en">
  Four-arm ablation across the Top-5 shuffle queries (wall, shuffle, and peak RSS).
</DdzRfAblationWidget>

Compare the last two rows closely. With almost identical shuffle bytes (140.3 vs. 141.6 GiB), adding Tier 1 semi-join hijack, saturation cutoffs, and AQE dynamic broadcast shaved another 28.68 s off the five queries (Q21 down from 91.94 s to 74.11 s, Q18 from 54.72 s to 48.06 s, Q09 from 54.91 s to 51.58 s) and slashed peak single-task RSS from 13.46 GiB to 7.93 GiB.

## All 22 queries: Big winners, and where it lost

Across all 22 SF1000 TPC-H queries, Auto mode fired 46 runtime filter edges (15 Tier 1 semi-joins, 28 Tier 2 blocked Blooms, and 3 saturated Blooms that fell back to Tier 0) plus 12 AQE broadcast promotions, with 22/22 exact row-level verification.

Total S3 shuffle dropped from 833.62 GiB to 271.88 GiB (-67.4%, a 3.07× cut that saved 561.74 GiB of S3 writes). Total wall clock fell from 879.24 s to 696.74 s (-20.8% / 1.26×, saving 182.50 s), and peak task RSS dropped from 13.71 GiB to 7.93 GiB (-42.1%). Alongside Q17 (2.52×) and Q09 (1.97×), Q22 sped up from 27.14 s to 16.16 s (1.68×, shuffle -77.7%), Q05 from 62.16 s to 38.68 s (1.61×), and Q08 from 74.01 s to 58.81 s (1.26×), while Q11, Q12, Q19, and Q20 cut shuffle by 91% to 99.5%.

Still, hiding the regressions would miss half the lesson. A few queries got slightly slower, and they show the exact tax this architecture charges:

- Q02 cut its shuffle right in half (36.60 GiB down to 18.38 GiB, saving 18.22 GiB), yet wall time crept up from 37.58 s to 39.65 s (+2.07 s). The culprit is graph depth: Q02 has 18 stages, 273 tasks, and 5 RF edges. Coordinator filter assembly alone added 4.82 s serially, and forcing build-before-probe on every edge turned parallel subtrees into a single chain.
- Q14 (15.56 to 17.97 s), Q15 (17.50 to 20.15 s), and Q16 (12.58 to 14.79 s) all hit the same break-even line: baseline shuffle was already small (1.8–5.3 GiB), so spending 1.3–1.7 s merging and uploading a 48 MiB Bloom Parquet file—and joining it on 16 workers—cost more than writing a few hundred megabytes less to S3.
- Scan-only Q01 (12.25 to 15.25 s) and Q06 (10.89 to 11.24 s) have zero RF edges; that 3 s swing is normal run-to-run S3 Standard cold-read variance on cloud hardware, which is worth noting openly rather than blaming on filters.

## Same shuffle bytes—so why is it still 1.84× slower?

The sharpest comparison comes when we put `duckdb-scales-zero` with all three SQL filter tiers next to a native distributed engine, [GooseDB](https://github.com/GeeseLabs/GooseDB), on the exact same 16 `i8g.2xlarge` cluster cold-reading the exact same 231 GiB SF1000 S3 Parquet dataset:

<DdzRfCompareWidget lang="en">
  Same-hardware 16-node SF1000 comparison across all 22 queries (overview and per-query shuffle).
</DdzRfCompareWidget>

Two things jump off that chart.

First, the SQL tricks genuinely worked on the shuffle metric. Pure-SQL runtime filters brought `duckdb-scales-zero` down from 833.62 GiB to 271.88 GiB—actually slightly *less* data written to S3 than GooseDB's native S3 Shuffle at 282.9 GiB. On shuffle-bound queries like Q09, runtime dropped from 101.72 s to 51.58 s, coming within 1.19× of GooseDB S3 Shuffle's 43.39 s.

Second, even after completely closing the shuffle-volume gap, GooseDB over regular S3 Standard is still 1.84× faster (379.01 s vs. 696.74 s), and GooseDB Direct TCP is 2.83× faster (245.95 s vs. 696.74 s). Those remaining 318 seconds sit behind two structural walls that SQL expressions cannot fix.

One wall is cold S3 scan speed. Look at zero-shuffle Q01 and Q06: GooseDB's native async coalesced S3 reader finishes in 5.85–7.02 s and 3.64–4.35 s, while DuckDB's `httpfs` takes 12.25–15.25 s and 10.89–11.24 s. Before a single join runs, cold S3 scan bandwidth already opens a 2.1× to 2.7× gap.

The other wall is the per-stage re-encoding and barrier tax. A native distributed engine streams internal LZ4 frames between stages and pushes runtime filters as in-memory bitsets the instant a build operator finishes. When you drive isolated single-node processes by slicing SQL, even 153 MiB of surviving data still pays the full ceremony on every stage: encode Parquet, upload to S3, commit a manifest, assemble the filter on the coordinator, re-read Parquet on the next wave, and re-plan SQL—with every RF edge locking a hard build-before-probe barrier. That's why 18-stage Q02 still takes 39.65 s even after cutting shuffle in half (vs. 8.63 s on GooseDB S3 and 5.00 s on Direct TCP), and why Q17 still takes 29.42 s even after erasing 99.86% of its shuffle (vs. 7.12 s on GooseDB S3 and 5.33 s on Direct TCP).

---

Looking back, this whole experiment felt like taking a commuter car whose hood you're not allowed to open, bolting on aero panels and dialing in tire pressure until its drag coefficient matches a sports car. You really do go faster on the straightaways and burn far less fuel—and then you floor it and feel the same pause every time the transmission shifts. For anyone wrapping a single-node engine in SQL slicing and object storage, these three tiers of pure-SQL runtime filters show two things clearly: you really can cut two-thirds of an 833 GiB shuffle without touching a line of C++, and once you do, the ceiling that remains is the process boundary you chose not to open.

---

*Methodology note: All runs used 16 AWS `i8g.2xlarge` Spot instances in `us-east-1` (Graviton4, 8 vCPU / 64 GiB RAM / 1.875 TB NVMe each; 128 vCPU / 1 TiB RAM total), capped at 8 threads and 52 GiB per worker. The dataset is 1 TB TPC-H (SF1000) stored as 770 ZSTD Parquet files (231.00 GiB total) read cold from regular S3 Standard over a VPC Gateway Endpoint. `duckdb-scales-zero` ran stock DuckDB 2.0.1 with Snappy exchange files and an 8 MiB AQE broadcast threshold; GooseDB reference runs used the same hardware class and S3 dataset under cold reads. All 22 queries passed exact row-by-row verification against reference outputs.*
