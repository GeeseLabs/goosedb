---
title: "4. Types, Columnar Vectors & Functions"
description: How GooseDB lays out data in 64-byte aligned memory — Flat/Dictionary/Constant vectors, 16-byte StringView, lazy SelectivityVector masks, zero-copy GooseFrames, and the unified function registry.
---

# 4. Types, Columnar Vectors & Functions

Execution speed in an analytical engine is decided long before a hash join runs: it is decided by **how bytes sit in L1/L2 cache** and **how often data has to be copied** between scans, filters, expressions, spill files, and network shuffles. Row-oriented layouts blow cache lines on unused columns; naive columnar layouts waste cycles compacting arrays after every `WHERE` clause or serializing/deserializing batches every time rows cross a spill or shuffle boundary.

GooseDB splits data representation across three zero-I/O core crates: **`goose-ir`** defines the type system, **`goose-vector`** owns 64-byte aligned columnar memory and zero-copy framing, and **`goose-function`** holds the single registry of scalar, aggregate, and window kernels shared by the binder and executor.

<ArchDiagram id="vector-memory-layout" />

## Data Types and Exact Arithmetic Guarantees

GooseDB supports a compact, strictly typed analytical type system:

- **Signed and unsigned integers**: `Int8`–`Int64`, `UInt8`–`UInt64`, with bitwise kernels and **checked arithmetic**—integer overflow returns a typed error rather than silently wrapping. Mixing `UInt64` with a signed integer promotes to `Decimal(20, 0)`, which represents every value of both without precision loss.
- **Logic and floating point**: `Boolean`, `Float32`, `Float64`.
- **Exact numeric and temporal**: `Decimal128`, `Date32`, `TimestampMicros`.
- **Text and raw bytes**: `Utf8` and `Binary` are kept strictly distinct. Binary literals use `X'...'` and dedicated functions (`OCTET_LENGTH`, `HEX`, `UNHEX`).
- **Semi-structured**: `Variant`, a self-describing binary value whose root is located via an **8-byte trailer** at the end of the payload—allowing nested JSON/Parquet/Iceberg fields to be traversed without reparsing text.

For user-facing syntax and widening matrices, see [Data Types](../reference/sql/data-types.md) and [SQL Type Rules](../reference/sql/type-rules.md).

<a id="vectors-and-buffers"></a>

## Columnar Vectors, 64-Byte Alignment & Shared Accounting

A batch of rows (`RowVector`) stores each column as an independent vector backed by **`AlignedBuffer<T>`** or **`AlignedSlab`**, both aligned to **64-byte cache-line / SIMD boundaries**.

Two invariants keep memory both fast and accurately accounted for:

1. **Reference-counted buffers counted once.** When multiple vectors or expressions slice or share the same backing buffer, `MemoryPool` bills the underlying allocation exactly once rather than double-charging shared views.
2. **Three physical encodings without eager decompression.** Every column vector is one of:
   - **Flat**: one value per row in a contiguous aligned buffer.
   - **Dictionary**: integer indices pointing into a shared dictionary of distinct values (preserving compression from Parquet/Iceberg/`.goose` right through filters and joins).
   - **Constant**: a single scalar broadcast logically across every row in the batch.

Kernels dispatch across type and encoding via `ConcreteType` and `ConcreteVector`, generated deterministically with `macroweave` macros so hot inner loops stay monomorphized without hand-written combinatorial boilerplate.

## Strings and Binary Values: 16-Byte `StringView` / `BinaryView`

Variable-length strings are the classic enemy of columnar performance: offset arrays require indirect memory loads even for short codes like `'US'` or `'PAID'`, and copying rows during filtering or hashing allocates constantly.

GooseDB stores both `Utf8` and `Binary` values as fixed **16-byte C-compatible views** (`StringView`, `BinaryView`):

- **Short values (`<= 12` bytes)** live completely inline inside the 16-byte view—zero pointer chasing, zero arena lookup.
- **Longer values (`> 12` bytes)** store their leading bytes (prefix) inline alongside a handle into a backing arena. Equality and ordering checks reject almost all mismatches by comparing the inline length and prefix bytes alone before ever touching the arena.

## Selection Masks: Lazy Compaction After Filters

When `WHERE o.order_date >= DATE '2026-01-01'` eliminates 70% of a batch, copying the surviving 30% of every other column immediately burns memory bandwidth for rows that might be filtered again by the next predicate.

Instead, filters update a **`SelectivityVector`**—a compact 1-bit-per-row bitmap attached to the batch. Downstream expressions and operators read only set bits; physical compaction is deferred until an operator actually needs dense contiguous memory (such as building a hash table or writing an exchange chunk).

## `GooseFrame` (`GSF1`): Zero-Copy Across Shuffle and Spill

A `RowVector` must leave the engine in two places: when spilled to `--scratch-dir` and when shipped over TCP or object storage during a distributed shuffle. Converting to a row-oriented or unaligned wire format would force a full decode copy on the receiving worker.

**`GooseFrame`** is GooseDB's binary batch envelope: it starts with the 4-byte magic **`GSF1`** (version 1) and **preserves the 64-byte alignment of every column buffer inside the frame**. When a worker receives a shuffle chunk or reloads a spilled block into an aligned buffer, it constructs column vectors directly over the frame in place—zero buffer copy.

## The Unified Function Registry (`goose-function`)

Splitting type checking (in the SQL binder) from kernel execution (in the executor) invites silent drift: a binder accepts an overload the executor forgot to implement, or zone-map pruning makes a monotonicity assumption the kernel violates.

`goose-function` eliminates that split by putting **every scalar, aggregate, and window function in one shared registry** (`registry.rs`):

- **Binder** queries `check.rs` to resolve overloads and insert exact casts.
- **Executor** invokes the registered vectorized kernel for the exact resolved signature.
- **Storage pruning** queries `range.rs`: given the min/max range of input columns from a Parquet row group or `.goose` stripe, the registry derives safe output bounds for expressions so zone-map pruning skips impossible stripes without duplicating expression semantics.

## Code Entry Points & Next Steps

- `crates/goose-ir/src/types.rs`, `decimal.rs`, `variant/`: core type definitions, checked decimal arithmetic, and `Variant` binary layout.
- `crates/goose-vector/src/buffer.rs`, `vector/`, `concrete.rs`: 64B aligned buffers, Flat/Dictionary/Constant vectors, `StringView`/`BinaryView`, and `macroweave` dispatch.
- `crates/goose-vector/src/bitmap.rs`: `SelectivityVector` lazy filtering masks.
- `crates/goose-vector/src/frame.rs`: `GooseFrame` (`GSF1`) zero-copy serialization.
- `crates/goose-function/src/registry.rs`, `check.rs`, `range.rs`: unified function signatures, type checks, kernels, and range-pruning bounds.
- **Previous:** [← 3. SQL Front End](./sql.md) · **Next:** [5. Two-Pass Optimizer →](./optimizer.md)
