# GooseDB Triathlon Leg 2: Skew & Zero-Swap Low-Memory Survival Harness

Reproducible pathological data-skew and zero-swap cgroup v2 memory-starvation suite covering six survival cases:

1. **`heavy_hitter_join`** — 40% of probe rows concentrated on a single hot key with 4x build fanout plus a high-cardinality long tail and wide payloads, forcing Grace hash join spill under skew.
2. **`high_card_wide_agg`** — Millions of unique wide-string grouping keys (`~175 B` each) with high-cardinality `COUNT(DISTINCT)`, forcing external hash aggregation spill.
3. **`varlen_sort_window`** — Mixed `10 B` to `64 KiB` variable-length rows sorted and windowed (`ROW_NUMBER()` + running `SUM()`), verifying true byte-based memory accounting and external sort/window spilling.
4. **`multi_op_spill_chain`** — `Join -> HashAgg -> Window -> TopN` chained in one query sharing a single tight zero-swap memory pool, verifying global `MemoryBudget` fairness without deadlock or OOMKill.
5. **`distributed_skew_sigkill`** — 4-worker zero-swap Docker Flock executing skewed distributed join/shuffle while `worker-1` is terminated mid-query with `SIGKILL`, verifying zero surviving-node OOMs and exact automatic recovery.
6. **`concurrent_multi_query_pressure`** — 4 concurrent independent variable-length `HashAgg` and skewed `HashJoin` queries sharing one zero-swap cgroup container, verifying multi-query spill progress without livelock or OOMKill.

## Quick Start

Run the unit tests (no Docker or binary required):

```bash
python3 -m unittest scripts/triathlon/test_leg2_skew_starvation.py -v
```

Run GooseDB locally under strict `512 MiB` zero-swap Docker cgroups (`--scale 1.0`, auto-cleaned temporary data):

```bash
python3 -m scripts.triathlon.leg2_skew_starvation \
  --goose-bin target/release/goose \
  --mem-mib 512 \
  --scale 1.0 \
  --engines goose \
  --output-json /tmp/triathlon-leg2-goose.json
```

Scale up on a cloud host (e.g. `4 GiB` zero-swap container against `~60-80 GiB` logical state):

```bash
python3 -m scripts.triathlon.leg2_skew_starvation \
  --goose-bin target/release/goose \
  --mem-mib 4096 \
  --scale 12.0 \
  --cpus 8 \
  --engines both \
  --duckdb-bin /usr/local/bin/duckdb \
  --output-json /tmp/triathlon-leg2-cloud.json
```
