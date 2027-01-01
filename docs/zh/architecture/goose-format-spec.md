---
title: "10. 原生 .goose 线协议规范"
description: 不可变单表 .goose 列存文件的字节级正式规范——64 KiB 单次尾部读打开、rkyv FooterEnvelope 演进契约、StripeBatch、PGI1、GOF1、13 种活跃页编码（0..=13）、FSST 字典、嵌套列树与故障关闭不变量。
source: /architecture/goose-format-spec
---

# 10. 原生 `.goose` 线协议规范

Parquet 与 Apache Iceberg 是 GooseDB 的主力开放交换格式，但云原生分析负载在传统 Parquet 布局上长期面临两大摩擦：对象存储上读取 Footer 与 Page Index 需要多次往返（Round-Trip），以及在高速 NVMe 与点查/过滤场景下缺乏轻量代数 SIMD 编码与亚页随机寻址能力。

`.goose` 是 GooseDB 原生的不可变单表列存格式（`FILE_VERSION = 1`，魔数 `GOOSEDB1`），围绕**对象存储单次 64 KiB 尾部读打开**、**`rkyv` 零拷贝 Footer 解码**、**代数优先 SIMD 页编码**（`PforFastLanes1024`、`AlpFloat`、`DictRle`、`Fsst`、`VariantShredded`）、**64 行 Tile 亚页点查**、**原生前序嵌套 `Struct`/`List`/`Map` 列树**以及**全块 CRC32 校验故障关闭**设计。每个不可变文件存储一张表；SQL 选项见 [原生 `.goose` 格式参考 (EN)](/reference/formats/goose-format)，扫描与两级缓存集成见 [第 9 章：存储、缓存与 I/O 调度](./storage.md)。

## 1. 文件布局与帧结构

以下字节区间均为左闭右开 `[start, end)`，所有多字节整数采用小端序（Little-Endian），所有校验和采用 IEEE CRC32（`crc32fast`）。磁盘格式版本号 `FILE_VERSION = 1`，合法文件最小长度为 `68` 字节（`12 B` 文件头 + `56 B` 文件尾）。

| 字节偏移 | 大小 | 内容 |
| --- | --- | --- |
| `0..8` | `8 B` | 文件头魔数 `b"GOOSEDB1"` |
| `8..10` | `2 B` | `version: u16 = 1` |
| `10..12` | `2 B` | `flags: u16 = 0`（非零故障关闭） |
| `12..pgi_offset` | 变长 | 顺序不可变 Stripe 数据区（列数据页、必需 Sidecar、建议性跳过索引） |
| `pgi_offset..footer_offset` | 变长 | 全文件连续 `PGI1` 页索引区（按列优先顺序紧密排列） |
| `footer_offset..file_len - 56` | `>= 1 B` | `FooterEnvelope::V1(GooseFileFooter)`（`rkyv`，可选原始 LZ4 块压缩） |
| `file_len - 56..file_len` | `56 B` | 定长 `FileTrailer` |

### 1.1 `FileTrailer` 与故障关闭校验顺序

下表偏移相对于 56 字节 `FileTrailer` 起始位置（`file_len - 56`）：

| 相对偏移 | 字段 | 语义 |
| --- | --- | --- |
| `0..8` | `footer_offset: u64` | Footer 起始偏移（`>= 12`） |
| `8..12` | `footer_comp_len: u32` | 存储 Footer 字节数（`>= 1`，且 `footer_offset + footer_comp_len == file_len - 56`） |
| `12..16` | `footer_uncomp_len: u32` | 解压后 `rkyv` 字节数（`1..=64 MiB`，防压缩炸弹上限） |
| `16..20` | `footer_crc32: u32` | `[footer_offset .. file_len - 56)` 的 IEEE CRC32 |
| `20` | `footer_codec: u8` | `0` = 未压缩，`1` = 原始 LZ4 块（其他值故障关闭） |
| `21` | `reserved: u8` | 必须为 `0` |
| `22..24` | `version: u16` | 必须等于 `FILE_VERSION`（`1`） |
| `24..32` | `incompat_features: u64` | 不兼容特性位掩码（见下表） |
| `32..40` | `ro_compat_features: u64` | 只读兼容特性位掩码（v1 为 `0`） |
| `40..44` | `reserved2: u32` | 必须为 `0` |
| `44..48` | `trailer_crc32: u32` | 尾部 `0..44` 字节的 IEEE CRC32 |
| `48..56` | `magic: [u8; 8]` | 必须等于 `b"GOOSEDB1"` |

已定义的 `incompat_features` 位：

| 比特位 | 常量名 | 语义 |
| --- | --- | --- |
| `1 << 0` | `FILE_INCOMPAT_NESTED_TYPES` | **当且仅当**文件包含 `Struct`/`List`/`Map` 嵌套 Schema 与 `goose.nested_tree.v1` Footer 扩展时置位。所有平表文件**必须**保持 `incompat_features = 0`。 |
| `1 << 1..63` | 保留 | 必须为 `0`；读端遇到未知不兼容位必须返回 `DataCorruption` 故障关闭。 |

读端严格按如下故障关闭顺序校验：
`file_len >= 68` → `magic == b"GOOSEDB1"` → `trailer_crc32` → `version == 1` → `reserved == 0 && reserved2 == 0` → `incompat_features & !SUPPORTED == 0` → `footer_codec ∈ {0, 1}` → 精确边界 `footer_offset + footer_comp_len == file_len - 56` 且 `footer_offset >= 12` → `1 <= footer_uncomp_len <= 64 MiB` → 编解码长度一致性 → `footer_crc32` → LZ4 解压（若 `codec == 1`）→ `rkyv::access::<ArchivedFooterEnvelope>` → Schema、扩展记录与条带校验。

默认尾部读取窗口为 `64 KiB`（`DEFAULT_TAIL_READ_BYTES`）。由于全部 `PGI1` 页索引紧贴 `footer_offset` 连续落盘，中小文件一次 64 KiB Range GET 即可同时命中 Footer 与全部页索引（零额外 I/O）；大文件亦可在一次连续 Range GET 内拉取页索引区。当 `footer_uncomp_len > 64 KiB` 时写端尝试 LZ4，仅在严格变小时采用。

## 2. `FooterEnvelope` 演进契约

`GooseFileFooter` 由版本化零拷贝 `rkyv` 枚举 `FooterEnvelope` 封装：

```rust
pub enum FooterEnvelope {
    V1(GooseFileFooter),
}
```

格式通过四层正交扩展机制演进，在保持 `FooterEnvelope::V1` 与 `FILE_VERSION = 1` 长期线协议稳定的同时保留零拷贝读取能力：

1. **增量元数据（`GooseFileFooter.extensions: Vec<(String, Vec<u8>)>`）**：带版本号的 `(key, payload)` 扩展表。可选扩展可被旧读端安全忽略；影响语义的扩展与 `FileTrailer.incompat_features` 比特位配对，确保旧读端故障关闭。
2. **列块辅助流目录（`StripeBatch.streams`）**：开放 `kind: u16` 判别码配合互斥标志位 `STREAM_FLAG_REQUIRED (1 << 0)`（未知类型故障关闭）与 `STREAM_FLAG_ADVISORY (1 << 1)`（未知类型向前兼容跳过）。
3. **页级扩展（`PGI1`）**：自描述 `fixed_entry_bytes`、`incompat_flags`/`compat_flags` 与页级 TLV 统计块（`kind: u8`、`len: u16`、`payload`）。
4. **破坏性 Footer 变更（`FooterEnvelope::V2(...)`）**：仅用于修改 `GooseFileFooter` 自身字段布局；`V1` 归档永久保持向后可读。

### 2.1 已定义 Footer 扩展

| 扩展键名 | 必需不兼容标志 | 二进制负载布局 |
| --- | --- | --- |
| `"goose.length_stats.v1"` | 无（可选） | `version: u8 = 1`、`col_count: u32`，随后 `col_count` 条按 `col_idx` 严格升序的记录 `[col_idx: u32, global: LengthRange (17 B), stripe_count: u32, stripe_ranges: [LengthRange; stripe_count]]`。持久化 `Utf8`/`Binary` 字节/字符长度上下界，支撑无分组 `MIN/MAX(LENGTH(...))` 元数据直折与长度区间剪枝。 |
| `"goose.nested_tree.v1"` | `FILE_INCOMPAT_NESTED_TYPES`（`1 << 0`） | `version: u8 = 1`、`node_count: u32`（等于 `schema.fields.len()`）、`child_counts: [u32; node_count]`，按前序 DFS 对应列树（见 [第 5 节](#5-嵌套列树file_incompat_nested_types)）。 |

### 2.2 `GooseFileFooter` 与 `StripeBatch`

`GooseFileFooter` 包含 `schema: GooseSchema`、`total_rows: u64`、`total_storage_bytes: u64`、`stripes: StripeBatch`、`column_summaries: Vec<TableColumnSummary>`、`options: WriteOptions`、`metadata: BTreeMap<String, String>`、`sort_keys: Vec<SortKey>` 与 `extensions`。

- `SortKey` 通过 `field_id: u32`、`descending: bool` 与 `nulls_first: bool` 描述聚簇排序键。
- `TableColumnSummary` 保存表级 `null_count`、`storage_bytes`、`logical_bytes`、编码后的 `min_scalar`/`max_scalar`、精确去重数 `exact_distinct` 以及 `hll_registers`（`p = 10` 的 1,024 寄存器 HyperLogLog，逐元素取最大值合并）。
- `StripeBatch` 按列优先 SoA 存储 `S` 个 Stripe（`<= 1,048,576`）× `C` 列（`<= 131,072`），块 `(stripe, column)` 位于 `chunk_idx = column * S + stripe`：

| 字段 | 长度 | 含义 |
| --- | --- | --- |
| `stripe_ids`, `stripe_rows` | `S` | 条带编号与根表行数（`1..=1,048,576`） |
| `uncompressed_len`, `logical_bytes`, `null_count` | `S * C` | 解压页字节数、逻辑预算字节数、空值计数 |
| `distinct_kind`, `distinct_value` | `S * C` | `Unknown`（`0`）、`Exact`（`1`）或 `Approximate`（`2`） |
| `paged_data_offset`, `paged_data_len` | `S * C` | 列块页数据字节跨度（仅空 `List`/`Map` 子列块允许 `data_len == 0`） |
| `paged_page_index` | `S * C` | 24 字节 `BlockSpan`，指向尾部连续区的 `PGI1` |
| `paged_page_count`, `paged_physical_type` | `S * C` | 页数与 `PhysicalType` |
| `min_scalars`, `max_scalars` | `ScalarPool` | 条带级 Zone Map 边界（`offsets: [u32; S*C + 1]` + `data`） |
| `streams` | 稀疏 | 按 `(chunk_idx, kind)` 严格排序的 `StreamSpan { chunk_idx, kind, flags, span }` |
| `chunk_metadata` | 稀疏 | 按 `chunk_idx` 排序的 `(chunk_idx, key, value)` |

`StreamKind` 判别码：`Dictionary = 1`（`REQUIRED`）、`FsstTable = 2`（`REQUIRED`）、`ZstdDict = 3`（`REQUIRED`）、`BloomFilter = 4`（`ADVISORY`）、`PageDictMask = 5`（`ADVISORY`）、`VarlenOffsets = 6`（`REQUIRED`）。

`ScalarPool` 边界类型标签：`1` Boolean、`2..=5` `Int8..Int64`、`6..=9` `UInt8..UInt64`、`10` `Float32`、`11` `Float64`、`12` `Utf8`、`13` `Binary`、`14` `Date32`、`15` `i64` 纳秒时间戳、`16` `Decimal128`、`21` `i128` 宽纳秒时间戳；`17`/`18` 标记 64 字节前缀截断下界，截断上界在 64 字节内递增最右侧可进位字节/Unicode 标量后写入 `12`/`13`（不可进位则省略）。

### 2.3 建议性跳过索引

`BloomFilter`（`4`）与 `PageDictMask`（`5`）以 `STREAM_FLAG_ADVISORY` 无压缩存储（`compressed_len == uncompressed_len`），损坏或越界时按故障开放策略跳过而不中断扫描。

- **`PageDictMask`**：`rows * ceil(page_count / 8)` 字节（码优先），`rows` 为字典大小（`<= 4,096`）或 2 的幂桶数（`>= 64`）；位 `p % 8` 置 `1` 表示页 `p` 出现该字典码。
- **`BloomFilter`**：8 字节头（`version = 1`, `hash = 1`, `[0, 0]`, `block_count: u32` ∈ `1..=8,192`）+ `block_count` 个 32 字节分块（8 × `u32`）。使用种子 `0` 的 **XXH3-64**（10 bits/去重值）：块号 `((h >> 32) * block_count) >> 32`，字 `i` 置位 `((h as u32).wrapping_mul(SALT[i])) >> 27`。

## 3. 类型系统

每列由 7 种 `PhysicalType`（`0=Null`, `1=Boolean`, `2=Int64`, `3=UInt64`, `4=Float64`, `5=Int128`, `6=Binary`）与 `GooseLogicalType` 组合还原 SQL/Arrow 逻辑类型：

- 有符号/无符号 8/16/32 位整数与 `Date32` 底层均为 `Int64`；`UInt64` 为 `UInt64`；`Float32`/`Float64` 物理标记 `Float64`（页内分别按 4B/8B 紧致存储）；
- `TimestampMicros` 优先存 `Int64` 纳秒，超界列块自动拓宽至 `Int128`；`Decimal(p <= 18, s)` 存 `Int64`，`Decimal(p > 18, s)` 存 `Int128`（单列块全值可容纳时允许窄化为 `Int64`）；
- `Utf8`/`Binary`/`Variant` 底层均为 `Binary`；
- `Struct`（`PhysicalType::Boolean`）、`List`（`PhysicalType::UInt64`）与 `Map`（`PhysicalType::UInt64`）配合 `FILE_INCOMPAT_NESTED_TYPES` 与 `goose.nested_tree.v1` 使用。

## 4. 分页列块、`PGI1`、Sidecar 与页编码

```text
paged_data_offset
│ page 0 │ page 1 │ … │ page n-1 │ dict? │ fsst? │ zstd_dict? │ GOF1 offsets? │ page_dict_mask? │
```

### 4.1 `PGI1` 页索引

16 字节头（`b"PGI1"`, `version: u16 = 1`, `fixed_entry_bytes: u16 = 26`, `incompat_flags: u16` [`bit 0 = SUB_BLOCKS`, `bit 1 = SPLIT_OFFSETS`], `compat_flags: u16`, `page_count: u32`），随后每页 26 字节定长头（`rel_offset`, `compressed_len`, `uncompressed_len`, `crc32`, `num_rows`, `null_count`, `PageEncoding: u8`, `PageCodec: u8`）+ `stats_len: u16` + TLV 统计项：

- `STAT_KIND_MINMAX = 1`：页级极值（字节串仅当 `truncated_flags == 0` 参与剪枝）；
- `STAT_KIND_SUB_BLOCKS = 2`：`count: u16` + `count × 21 B` 子块描述符；
- `STAT_KIND_LENGTH_RANGE = 3`：17 字节 `LengthRange`（`flags` 含 `HAS_NON_NULL`/`ALL_ASCII`/`EXACT` + 4 × `u32` 字节/字符长度上下界）。

### 4.2 Sidecar 线格式

- **字典 Sidecar（`StreamKind::Dictionary = 1`）**：4 字节小端 `header: u32`：
  - `bit 31`（`0x8000_0000`, `DICT_ENTRIES_ZSTD`）：负载为 Zstd 压缩帧；
  - `bit 30`（`0x4000_0000`, `DICT_ENTRIES_FSST`）：与 `bit 31` 互斥，仅用于 `Utf8`/`Binary` 列；负载为 `[offsets: u32 × (count + 1)][fsst_encoded_bytes]`，配合本列块 `StreamKind::FsstTable` 实现单条目 O(1) 随机解压；
  - `bits 29..17`（`0x3FFE_0000`）：保留位，非零故障关闭；
  - `bits 16..0`（`0x0001_FFFF`）：字典条目数 `count`（`1..=65,536`）。
- **FSST 符号表（`StreamKind::FsstTable = 2`）**：`nsyms: u8`（`<= 255`）+ `nsyms` 条 `[len: u8 (1..=8)][symbol bytes]`，同时服务 `PageEncoding::Fsst` 与 `DICT_ENTRIES_FSST`。
- **`GOF1` 块（`StreamKind::VarlenOffsets = 6`）**：12 字节头（`b"GOF1"`, `version: u16 = 1`, `flags: u8`, `reserved: u8 = 0`, `page_count: u32`）：
  - **变长拆流模式（`flags & (1 << 1) == 0`，`bit 0 = IS_UTF8`）**：`page_count × 9 B` 目录 + 每页记录 `[page_flags (kind, IS_ASCII, HAS_UTF8_DELTA, PAGE_FLAG_TILE_PREFIX = 1 << 4)][NullHeader][tile_prefix: u32 × ceil(num_rows / 64) 若置位 TILE_PREFIX][FOR-bitpack byte_len][FOR-bitpack utf8_delta]`。`num_rows > 64` 的变长页默认写入 64 行累计字节偏移检查点，支撑 O(1) Tile 字节区间定位。
  - **嵌套子行跨度模式（`flags == OFFSETS_FLAG_CHILD_SPANS = 1 << 1`）**：紧随 12 字节头写入 `(page_count + 1)` 个小端 `u64` 累计子行偏移（`offsets[0] == 0`，单调非减，`offsets[page_count] == M`），将父页 `p` 精确映射到子行 `[offsets[p], offsets[p + 1])` 与子页 `[offsets[p] >> 12 .. (offsets[p + 1] + 4095) >> 12)`。

### 4.3 `NullHeader` 与 13 种活跃页编码（`0..=13`，标签 `7` 保留）

除 `SubBlocks`、`VariantShredded` 与 `GOF1` 拆流数据页外，所有解压页均以 1 字节 `NullHeader` 开头：`0` 全非空、`1` 全空（无体部）、`2` 混合空值（紧随 `ceil(num_rows / 8)` 字节位图，位 `1` 表示非空）。

| `PageEncoding` | 标签 | `NullHeader` 后页体布局 |
| --- | --- | --- |
| `Constant` | `0` | 单一常量值（4B/8B/16B/1B 或 `len: u32 + bytes`）；全空页省略。 |
| `Plain` | `1` | 定宽值数组、位打包布尔或内联/拆流变长字节。 |
| `ForBitPack` | `2` | `min`（8B）+ `bw: u8` + LSB-first `value - min` 位打包通道。 |
| `DeltaBitPack` | `3` | `first: i64` + `bw: u8` + 后续行 ZigZag 差值位打包。 |
| `Rle` | `4` | `runs: u32` + `values_len: u32` + `ForBitPack` 行程值 + LEB128 `run_len - 1`。 |
| `DictBitPack` | `5` | `bw: u8`（`0..=16`）+ LSB-first 字典码。 |
| `Fsst` | `6` | 经本列块 `fsst` 符号表编码的变长字节流。 |
| `SubBlocks` | `8` | 多个独立压缩的 `<= 1 MiB` `Plain` 子块（由 `STAT_KIND_SUB_BLOCKS` 描述）。 |
| `ByteStreamSplit` | `9` | `W ∈ {4, 8, 16}` 个字节转置通道（行 `r` 第 `b` 字节位于 `b * num_rows + r`）。 |
| `PforFastLanes1024` | `10` | `base: i64` + `bw: u8` + `exc_count: u16` + 1,024 行 FastLanes 16 通道转置块 + 尾部 + 可选异常索引与高位补丁。 |
| `AlpFloat` | `11` | 十进制无损缩放浮点（`flags/e/f/bw/min_enc/exc_count` + 16 路交错位打包 + IEEE-754 精确异常值）。 |
| `VariantShredded` | `12` | 分裂类型化字段页列表 + 可选残差 `Plain` `Variant` 页。 |
| `DictRle` | `13` | `num_runs: u16`（`1..=512`）+ `code_bw: u8`（`0..=16`）+ `0` + 严格递增 `run_ends: [u16; num_runs]`（末项 `== num_rows`）+ 位打包 `run_codes`。当 `num_runs <= 512` 且严格小于 `DictBitPack` 时自动选用，支持 O(log `num_runs`) 随机查值与 O(1) 常量 Tile 判定。 |

`PageCodec` 标签：`0 = None`、`1 = Lz4`（原始块）、`2 = Zstd`（窗口上限 `2^22` B）、`3 = ZstdDict`、`4 = Snappy`。

### 4.4 代数优先压缩门控与亚页点查

在 `CodecChoice::Auto` 且 `FastQuery` / `Balanced` 配置下，支持随机寻址的代数编码（`Constant`、`Plain`、`ForBitPack`、`DictBitPack`、`DictRle`、`PforFastLanes1024`、`AlpFloat`、`Fsst`）仅在通用压缩同时满足 **压缩率 `>= 20%` 且绝对收益 `>= 512 B`** 时才落盘压缩帧，否则保持 `PageCodec::None` 以保留字节级随机寻址能力。`RowFetchPlan` 与 `GooseFile::fetch_rows` 按 64 行 Tile 规划最小子页字节区间并以 4 KiB 窗口（单跨度上限 16 MiB）合并读取。

## 5. 嵌套列树（`FILE_INCOMPAT_NESTED_TYPES`）

在不改动 `FooterEnvelope::V1` 的前提下，嵌套 Arrow Schema（`Struct`、`List`、`LargeList`、`Map`）按前序 DFS 展平为物理列树：

1. `FileTrailer.incompat_features` 置位 `FILE_INCOMPAT_NESTED_TYPES = 1 << 0`（平表保持 `0`）；
2. `GooseFileFooter.extensions` 写入 `"goose.nested_tree.v1"`（`[version: u8 = 1][node_count: u32][child_counts: u32 × node_count]`）；
3. 节点约束与 I/O 裁剪：
   - **`Struct`**（`PhysicalType::Boolean`，`k` 个子列）：仅存空值位图（全非空为 2 字节 `Constant(true)`），与子列共享 1:1 页边界；未投影的 `Struct` 兄弟字段**零页读取、零字节 I/O**。
   - **`List`**（`PhysicalType::UInt64`，`1` 个子列）与 **`Map`**（`PhysicalType::UInt64`，`2` 个子列且 `key` 必须非空）：存储非负元素计数（空条目为 `0`）与 `GOF1` `ChildPageSpans`；子列在条带内持有 `M = sum(lengths)` 行（当 `M == 0` 时写 `page_count = 0` 空块与 16 字节空 `PGI1`）。父页被剪枝时，读端查 `ChildPageSpans` 仅拉取 `[c_p, c_{p+1})` 重叠子页（空跨度零子页 I/O）。

## 6. 核心实现与验证

`crates/goose-format` 保持零内部 `goose-*` 依赖：

- `crates/goose-format/src/file.rs`、`nested_tree.rs`：文件头/尾、`FooterEnvelope::V1`、`NestedTree` 与 `ChildPageSpans`；
- `crates/goose-format/src/paged/`：`PGI1`、`GOF1`、`dict_rle.rs`、`pfor.rs`、`fastlanes.rs`、`alp.rs`、`fetch_plan.rs`；
- `crates/goose-io/src/format/goose_db/`：`scan/fetch_rows.rs` 亚页点查与 `nested.rs` Arrow 嵌套读写。

- **上一章：** [← 9. 存储、缓存与 I/O 调度](./storage.md) · **下一章：** [11. 分布式阶段与 Shuffle →](./distributed.md)
