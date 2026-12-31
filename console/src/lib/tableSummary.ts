import { fmtBytes, fmtNum, quoteIdent, quoteSingleIdent } from "./format.ts";
import type { CatalogEntry, CatalogView, FieldDto, JobRecord, SchemaEntry, TableRecord } from "../types.ts";

export const AUTO_PROFILE_MAX_BYTES = 64 * 1024 * 1024; // 64 MiB
export const AUTO_PROFILE_MAX_ROWS = 500_000;
export const SMALL_ICEBERG_FILE_BYTES = 16 * 1024 * 1024; // 16 MiB

export const CATALOG_DISCOVERY_SQL = [
  "SELECT 'catalog' AS entry_kind, catalog_name, '' AS schema_name, '' AS relation_name, catalog_type AS rel_type, catalog_type AS format, read_only FROM system.catalogs",
  "UNION ALL",
  "SELECT 'schema' AS entry_kind, catalog_name, schema_name, '' AS relation_name, 'SCHEMA' AS rel_type, '' AS format, FALSE AS read_only FROM system.schemas",
  "UNION ALL",
  "SELECT 'table' AS entry_kind, catalog_name, schema_name, table_name AS relation_name, table_type AS rel_type, format, read_only FROM system.tables",
  "UNION ALL",
  "SELECT 'view' AS entry_kind, catalog_name, schema_name, view_name AS relation_name, 'VIEW' AS rel_type, 'view' AS format, FALSE AS read_only FROM system.views",
  "ORDER BY 1, 2, 3, 4;",
].join("\n");

export interface AutoProfileDecision {
  auto: boolean;
  reason?: string;
  estimatedBytes?: number;
  estimatedRows?: number;
}

export interface ConstantColumnInfo {
  isConstant: true;
  value: string | null;
}

export interface TablePropertyRow {
  key: string;
  value: string;
}

export interface IcebergSnapshotRow {
  snapshotId: string;
  parentId: string | null;
  committedAt: string;
  timestampMs: number | null;
  operation: string | null;
  summary: Record<string, string>;
}

export interface IcebergStorageSummary {
  dataFiles: number;
  smallFiles: number;
  deleteFiles: number;
  dataBytes: number;
  dataRecords: number;
  avgFileBytes: number;
  compactionRecommended: boolean;
  snapshots: IcebergSnapshotRow[];
}

export interface TableSummaryTarget {
  name: string;
  fq: string;
  namespace: string;
  catalogName?: string;
  catalogType?: string;
  schemaName?: string;
  tableName?: string;
  relationParts?: string[];
  tableType?: string;
  format?: string;
  kind: string;
  readOnly?: boolean;
  rows?: number | null;
  bytes?: number | null;
  location?: string | null;
  paths: string[];
  partitionBy: string[];
  snapshotId?: string | number | null;
  formatVersion?: number | null;
  fields: FieldDto[];
}

export interface StorageSchemeBadge {
  scheme: string;
  remote: boolean;
}

export interface SummarizeColumnRow {
  columnName: string;
  columnType: string;
  min: string | null;
  max: string | null;
  approxUnique: number | null;
  avg: number | null;
  std: number | null;
  q25: number | null;
  q50: number | null;
  q75: number | null;
  count: number | null;
  nullPercentage: number | null;
}

export interface DescribeColumnRow {
  name: string;
  dataType: string;
  nullable: boolean;
  partitionKey: boolean;
}

export interface TableSummaryCacheEntry {
  key: string;
  summarizeRows?: SummarizeColumnRow[];
  summarizeRowCount?: number | null;
  summarizeWallMs?: number;
  summarizeRanAtMs?: number;
  previewJob?: JobRecord;
  previewRanAtMs?: number;
  describedFields?: DescribeColumnRow[];
  estimatedRows?: number | null;
  estimatedBytes?: number | null;
  dryRunChecked?: boolean;
  properties?: TablePropertyRow[];
  propertiesLoaded?: boolean;
  icebergStorage?: IcebergStorageSummary | null;
  icebergStorageUnavailable?: boolean;
}

const MAX_CACHE_ENTRIES = 50;
const summaryCache = new Map<string, TableSummaryCacheEntry>();

function hashString(input: string): string {
  let hash = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return (hash >>> 0).toString(36);
}

/**
 * Compute a deterministic cache key scoped by table identity, snapshot version,
 * and optional active Goosefile.
 */
export function tableSummaryCacheKey(
  tableKey: string,
  snapshotId?: string | number | null,
  workspace?: string,
): string {
  const snap = snapshotId != null && String(snapshotId) !== "" ? String(snapshotId) : "latest";
  const ws = workspace?.trim() ?? "";
  return ws ? `${tableKey}::${snap}::ws:${hashString(ws)}` : `${tableKey}::${snap}`;
}

export function getCachedTableSummary(key: string): TableSummaryCacheEntry | undefined {
  const hit = summaryCache.get(key);
  if (!hit) return undefined;
  // Refresh insertion order for LRU eviction.
  summaryCache.delete(key);
  summaryCache.set(key, hit);
  return hit;
}

export function updateCachedTableSummary(
  key: string,
  patch: Partial<Omit<TableSummaryCacheEntry, "key">>,
): TableSummaryCacheEntry {
  const existing = summaryCache.get(key);
  const next: TableSummaryCacheEntry = {
    ...(existing ?? { key }),
    ...patch,
    key,
  };
  summaryCache.delete(key);
  summaryCache.set(key, next);
  while (summaryCache.size > MAX_CACHE_ENTRIES) {
    const oldest = summaryCache.keys().next().value;
    if (oldest === undefined) break;
    summaryCache.delete(oldest);
  }
  return next;
}

export function invalidateTableSummaryCache(key?: string): void {
  if (key === undefined) {
    summaryCache.clear();
  } else {
    summaryCache.delete(key);
  }
}

export function escapeSqlLiteral(val: string): string {
  return `'${val.replaceAll("'", "''")}'`;
}

export function isParquetPath(path: string): boolean {
  return /\.(?:parquet|parq|pq)$/i.test(path);
}

export function buildReadParquetSql(path: string): string {
  return `SELECT * FROM read_parquet(${escapeSqlLiteral(path)}) LIMIT 100;`;
}

export function buildReadPathSql(path: string, fallbackSql: string): string {
  const lower = path.toLowerCase();
  const base = lower.replace(/\.(?:gz|zst)$/i, "");
  if (isParquetPath(lower)) {
    return buildReadParquetSql(path);
  }
  if (/\.goose$/i.test(lower)) {
    return `SELECT * FROM read_goose(${escapeSqlLiteral(path)}) LIMIT 100;`;
  }
  if (/\.csv$/i.test(base)) {
    return `SELECT * FROM read_csv(${escapeSqlLiteral(path)}) LIMIT 100;`;
  }
  if (/\.tsv$/i.test(base)) {
    return `SELECT * FROM read_tsv(${escapeSqlLiteral(path)}) LIMIT 100;`;
  }
  if (/\.(?:jsonl|ndjson|json)$/i.test(base)) {
    return `SELECT * FROM read_jsonl(${escapeSqlLiteral(path)}) LIMIT 100;`;
  }
  return fallbackSql;
}

export function quoteRelation(fq: string, parts?: string[]): string {
  if (parts && parts.length > 0) {
    return parts.map(quoteSingleIdent).join(".");
  }
  return quoteIdent(fq);
}

/** Whether tables of this catalog type always belong to a named schema, even `default`. */
export function hasNamedSchemas(catalogType: string): boolean {
  return catalogType === "cas" || catalogType === "iceberg" || catalogType === "iceberg_rest";
}

/** Whether `system.schemas` advertises an explicit empty-string root schema for `catalogName`. */
export function catalogHasRootSchema(
  catalog: Pick<CatalogView, "schemas"> | null | undefined,
  catalogName: string,
): boolean {
  return catalog?.schemas.some((s) => s.catalog_name === catalogName && s.schema_name === "") ?? false;
}

/**
 * Whether `schemaName` represents the catalog's implicit root namespace and should be omitted
 * from qualified table names. For directory catalogs, `"default"` is implicit only when no
 * explicit `""` root schema is advertised; when `""` is present, `"default"` is a physical
 * subdirectory (`files.default.t` != `files.t`).
 */
export function isImplicitDefaultSchema(
  catalogType: string,
  schemaName: string,
  hasRootSchema = false,
): boolean {
  if (hasNamedSchemas(catalogType)) return false;
  if (catalogType === "directory") {
    return schemaName === "" || (!hasRootSchema && schemaName === "default");
  }
  return schemaName === "" || schemaName.toLowerCase() === "default";
}

export interface RelationEntryMeta {
  tableType?: string;
  format?: string;
}

/**
 * Whether an entry reported under `catalogName` is a built-in memory-catalog object (including
 * local temporary tables and session views even when a user mounts an external catalog named
 * `"memory"`).
 */
export function isLocalMemoryRelation(
  catalogName: string,
  catalogType: string,
  schemaName: string,
  meta?: RelationEntryMeta,
): boolean {
  const isDefaultSchema = schemaName === "" || schemaName.toLowerCase() === "default";
  if (!isDefaultSchema) return false;
  if (catalogType === "memory") return true;
  if (catalogName.toLowerCase() !== "memory") return false;
  const upperType = meta?.tableType?.toUpperCase();
  const lowerFmt = meta?.format?.toLowerCase();
  if (upperType === "LOCAL TEMPORARY" || lowerFmt === "memory") return true;
  return catalogType === "directory" && (upperType === "VIEW" || lowerFmt === "view");
}

export function relationPartsForSystemEntry(
  catalogName: string,
  catalogType: string,
  schemaName: string,
  tableName: string,
  hasRootSchema = false,
  meta?: RelationEntryMeta,
): string[] {
  if (isLocalMemoryRelation(catalogName, catalogType, schemaName, meta)) {
    return [tableName];
  }
  if (isImplicitDefaultSchema(catalogType, schemaName, hasRootSchema)) {
    return [catalogName, tableName];
  }
  const schemaSegments = schemaName ? schemaName.split(".") : ["default"];
  return [catalogName, ...schemaSegments, tableName];
}

export function qualifiedNameForSystemEntry(
  catalogName: string,
  catalogType: string,
  schemaName: string,
  tableName: string,
  hasRootSchema = false,
  meta?: RelationEntryMeta,
): string {
  return relationPartsForSystemEntry(catalogName, catalogType, schemaName, tableName, hasRootSchema, meta).join(".");
}

export function storageBadgeForUri(uri: string | null | undefined): StorageSchemeBadge | null {
  if (!uri) return null;
  const lower = uri.toLowerCase();
  if (lower.startsWith("s3://") || lower.startsWith("s3a://")) return { scheme: "S3", remote: true };
  if (lower.startsWith("gs://") || lower.startsWith("gcs://")) return { scheme: "GCS", remote: true };
  if (lower.startsWith("az://") || lower.startsWith("abfs://") || lower.startsWith("abfss://")) {
    return { scheme: "Azure", remote: true };
  }
  if (lower.startsWith("http:") || lower.startsWith("https:")) return { scheme: "HTTP", remote: true };
  if (lower.startsWith("file://") || uri.startsWith("/") || uri.includes("/")) {
    return { scheme: "Local", remote: false };
  }
  return null;
}

export function storageSchemeForTarget(
  target: Pick<TableSummaryTarget, "kind" | "format" | "catalogName" | "location" | "paths">,
): StorageSchemeBadge {
  const badge = storageBadgeForUri(target.location ?? target.paths[0]);
  if (badge) return badge;
  const kind = (target.format ?? target.kind).toLowerCase();
  if (kind === "sample" || target.catalogName?.toLowerCase() === "sample") {
    return { scheme: "Sample", remote: false };
  }
  if (kind === "memory" || kind === "temp") {
    return { scheme: "Memory", remote: false };
  }
  if (kind === "goose") return { scheme: "Local", remote: false };
  if (kind === "view") return { scheme: "View", remote: false };
  return { scheme: kind ? kind.toUpperCase() : "Catalog", remote: false };
}

/**
 * Decide whether clicking a table in the catalog should automatically trigger
 * a full-table `SUMMARIZE` scan, or pause behind an explicit user trigger.
 */
export function shouldAutoProfileTable(
  table: Pick<TableSummaryTarget, "kind" | "format" | "catalogName" | "rows" | "bytes" | "location" | "paths">,
  maxScanBytes?: number | null,
): AutoProfileDecision {
  const estimatedBytes =
    table.bytes != null && Number.isFinite(table.bytes) && table.bytes >= 0 ? table.bytes : undefined;
  const estimatedRows =
    table.rows != null && Number.isFinite(table.rows) && table.rows >= 0 ? table.rows : undefined;

  const effectiveMaxBytes =
    maxScanBytes != null && Number.isFinite(maxScanBytes) && maxScanBytes > 0
      ? Math.min(AUTO_PROFILE_MAX_BYTES, maxScanBytes)
      : AUTO_PROFILE_MAX_BYTES;

  if (estimatedBytes !== undefined && estimatedBytes > effectiveMaxBytes) {
    const scanText =
      estimatedRows !== undefined
        ? `Estimated scan ${fmtBytes(estimatedBytes)} (${fmtNum(estimatedRows)} rows)`
        : `Estimated scan ${fmtBytes(estimatedBytes)}`;
    return {
      auto: false,
      reason: `${scanText} — skipped automatic full-table profile`,
      estimatedBytes,
      estimatedRows,
    };
  }

  if (estimatedRows !== undefined && estimatedRows > AUTO_PROFILE_MAX_ROWS) {
    const scanText =
      estimatedBytes !== undefined
        ? `Estimated scan ${fmtBytes(estimatedBytes)} (${fmtNum(estimatedRows)} rows)`
        : `Estimated ${fmtNum(estimatedRows)} rows`;
    return {
      auto: false,
      reason: `${scanText} — skipped automatic full-table profile`,
      estimatedBytes,
      estimatedRows,
    };
  }

  const storage = storageSchemeForTarget(table);
  if (storage.remote && estimatedBytes === undefined && estimatedRows === undefined) {
    return {
      auto: false,
      reason: `Remote ${storage.scheme} table with unknown scan size — skipped automatic full-table profile`,
    };
  }

  return {
    auto: true,
    estimatedBytes,
    estimatedRows,
  };
}

/**
 * Detect whether a profiled column has a single constant non-null value
 * (`min === max` when both are non-null, or `approxUnique === 1` with non-null data).
 */
export function detectConstantColumn(col: SummarizeColumnRow): ConstantColumnInfo | null {
  const nullPct = col.nullPercentage ?? 0;
  if (col.count !== null && col.count > 0 && nullPct >= 99.95) {
    return null;
  }
  const minMaxEqual = col.min !== null && col.max !== null && col.min === col.max;
  const singleDistinct =
    col.approxUnique === 1 &&
    (col.min !== null || col.max !== null || (col.count !== null && col.count > 0));
  if (!minMaxEqual && !singleDistinct) {
    return null;
  }
  return {
    isConstant: true,
    value: col.min ?? col.max ?? null,
  };
}

export function buildSummarizeSql(fq: string, parts?: string[]): string {
  return `SUMMARIZE ${quoteRelation(fq, parts)};`;
}

export function buildPreviewSql(fq: string, limit = 100, parts?: string[]): string {
  return `SELECT *\nFROM ${quoteRelation(fq, parts)}\nLIMIT ${limit};`;
}

export function buildFullScanEstimateSql(fq: string, parts?: string[]): string {
  return `SELECT * FROM ${quoteRelation(fq, parts)};`;
}

export function buildDescribeSql(fq: string, parts?: string[]): string {
  return `DESCRIBE ${quoteRelation(fq, parts)};`;
}

export function buildSystemColumnsSql(catalogName: string, schemaName: string, tableName: string): string {
  return [
    "SELECT column_name, data_type, is_nullable",
    "FROM system.columns",
    `WHERE catalog_name = ${escapeSqlLiteral(catalogName)} AND schema_name = ${escapeSqlLiteral(schemaName)} AND table_name = ${escapeSqlLiteral(tableName)}`,
    "ORDER BY ordinal_position;",
  ].join("\n");
}

export function buildTablePropertiesSql(catalogName: string, schemaName: string, tableName: string): string {
  return [
    "SELECT key, value",
    "FROM system.table_properties",
    `WHERE catalog_name = ${escapeSqlLiteral(catalogName)} AND schema_name = ${escapeSqlLiteral(schemaName)} AND table_name = ${escapeSqlLiteral(tableName)}`,
    "ORDER BY key;",
  ].join("\n");
}

export function isIcebergTarget(target: Pick<TableSummaryTarget, "kind" | "format">): boolean {
  const fmt = (target.format ?? target.kind).toLowerCase();
  return fmt === "iceberg";
}

export function buildIcebergSnapshotsSql(fq: string, limit = 12): string {
  return `SELECT *\nFROM iceberg_snapshots(${escapeSqlLiteral(fq)})\nORDER BY committed_at DESC\nLIMIT ${limit};`;
}

export function buildIcebergFilesSummarySql(fq: string): string {
  return [
    "SELECT",
    "  COUNT(*) FILTER (WHERE content = 0) AS data_files,",
    `  COUNT(*) FILTER (WHERE content = 0 AND file_size_in_bytes < ${SMALL_ICEBERG_FILE_BYTES}) AS small_files,`,
    "  COUNT(*) FILTER (WHERE content <> 0) AS delete_files,",
    "  COALESCE(SUM(file_size_in_bytes) FILTER (WHERE content = 0), 0) AS data_bytes,",
    "  COALESCE(SUM(record_count) FILTER (WHERE content = 0), 0) AS data_records",
    `FROM iceberg_files(${escapeSqlLiteral(fq)});`,
  ].join("\n");
}

export function buildIcebergTimeTravelSql(
  fq: string,
  snapshotId: string | number,
  limit = 100,
  parts?: string[],
): string {
  const rawId = String(snapshotId).trim();
  if (!/^-?\d+$/.test(rawId)) {
    throw new Error(`Invalid Iceberg snapshot ID: ${rawId}`);
  }
  return `SELECT *\nFROM ${quoteRelation(fq, parts)} AT (VERSION => ${rawId})\nLIMIT ${limit};`;
}

export function buildIcebergOptimizeSql(fq: string, parts?: string[]): string {
  return `OPTIMIZE TABLE ${quoteRelation(fq, parts)} WITH (DATA, MANIFESTS);`;
}

function asNullableNumber(v: unknown): number | null {
  if (v === null || v === undefined || v === "") return null;
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  const parsed = Number(v);
  return Number.isFinite(parsed) ? parsed : null;
}

function asNullableString(v: unknown): string | null {
  if (v === null || v === undefined) return null;
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

function asBoolean(v: unknown, fallback = false): boolean {
  if (typeof v === "boolean") return v;
  if (typeof v === "string") {
    const lower = v.trim().toLowerCase();
    if (lower === "true" || lower === "yes" || lower === "1") return true;
    if (lower === "false" || lower === "no" || lower === "0") return false;
  }
  return fallback;
}

function columnIndexMap(columns: string[]): Map<string, number> {
  const map = new Map<string, number>();
  columns.forEach((name, idx) => map.set(name.toLowerCase(), idx));
  return map;
}

/**
 * Parse unified `system.{catalogs, schemas, tables, views}` discovery query rows into a `CatalogView`.
 */
export function parseCatalogDiscoveryRows(columns: string[], rows: unknown[][]): CatalogView {
  const idx = columnIndexMap(columns);
  const kindIdx = idx.get("entry_kind") ?? 0;
  const catIdx = idx.get("catalog_name") ?? 1;
  const schemaIdx = idx.get("schema_name") ?? 2;
  const relIdx = idx.get("relation_name") ?? 3;
  const typeIdx = idx.get("rel_type") ?? 4;
  const fmtIdx = idx.get("format") ?? 5;
  const roIdx = idx.get("read_only") ?? 6;

  const catalogMap = new Map<string, CatalogEntry>();
  const schemaSet = new Set<string>();
  const schemas: SchemaEntry[] = [];

  for (const row of rows) {
    const entryKind = asNullableString(row[kindIdx])?.toLowerCase();
    const catalogName = asNullableString(row[catIdx]);
    if (!entryKind || !catalogName) continue;
    if (entryKind === "catalog") {
      const catalogType = (asNullableString(row[typeIdx]) ?? "custom").toLowerCase();
      const readOnly = asBoolean(row[roIdx], false);
      catalogMap.set(catalogName, {
        catalog_name: catalogName,
        catalog_type: catalogType,
        read_only: readOnly,
      });
    } else if (entryKind === "schema") {
      const schemaName = asNullableString(row[schemaIdx]) ?? "default";
      const key = `${catalogName}\0${schemaName}`;
      if (!schemaSet.has(key)) {
        schemaSet.add(key);
        schemas.push({ catalog_name: catalogName, schema_name: schemaName });
      }
    }
  }

  const tableMap = new Map<string, TableRecord>();
  for (const row of rows) {
    const entryKind = asNullableString(row[kindIdx])?.toLowerCase();
    if (entryKind !== "table" && entryKind !== "view") continue;
    const catalogName = asNullableString(row[catIdx]);
    const tableName = asNullableString(row[relIdx]);
    if (!catalogName || !tableName) continue;
    const schemaName = asNullableString(row[schemaIdx]) ?? "default";
    const catInfo = catalogMap.get(catalogName);
    const catalogType = catInfo?.catalog_type ?? (catalogName === "memory" ? "memory" : "custom");
    if (!catInfo) {
      catalogMap.set(catalogName, {
        catalog_name: catalogName,
        catalog_type: catalogType,
        read_only: false,
      });
    }
    const schemaKey = `${catalogName}\0${schemaName}`;
    if (!schemaSet.has(schemaKey)) {
      schemaSet.add(schemaKey);
      schemas.push({ catalog_name: catalogName, schema_name: schemaName });
    }

    const identityKey = `${catalogName}\0${schemaName}\0${tableName}`;
    const existing = tableMap.get(identityKey);
    const hasRootSchema = schemaSet.has(`${catalogName}\0`);

    if (entryKind === "table") {
      const tableType = asNullableString(row[typeIdx]) ?? "BASE TABLE";
      const rawFormat = (asNullableString(row[fmtIdx]) ?? "custom").toLowerCase();
      const readOnly = asBoolean(row[roIdx], catInfo?.read_only ?? false);
      const isView = tableType.toUpperCase() === "VIEW" || rawFormat === "view";
      const isTemp = tableType.toUpperCase() === "LOCAL TEMPORARY";
      const kind = isView ? "view" : isTemp ? "temp" : rawFormat;
      const fq = qualifiedNameForSystemEntry(catalogName, catalogType, schemaName, tableName, hasRootSchema, {
        tableType,
        format: isView ? "view" : rawFormat,
      });
      tableMap.set(identityKey, {
        name: fq,
        catalog_name: catalogName,
        schema_name: schemaName,
        table_name: tableName,
        table_type: tableType,
        format: isView ? "view" : rawFormat,
        kind,
        read_only: isView ? true : readOnly,
        schema_fields: existing?.schema_fields ?? [],
      });
    } else if (!existing) {
      const fq = qualifiedNameForSystemEntry(catalogName, catalogType, schemaName, tableName, hasRootSchema, {
        tableType: "VIEW",
        format: "view",
      });
      tableMap.set(identityKey, {
        name: fq,
        catalog_name: catalogName,
        schema_name: schemaName,
        table_name: tableName,
        table_type: "VIEW",
        format: "view",
        kind: "view",
        read_only: true,
        schema_fields: [],
      });
    }
  }

  return {
    catalogs: Array.from(catalogMap.values()),
    schemas,
    tables: Array.from(tableMap.values()),
  };
}

export function parseSystemColumnsRows(columns: string[], rows: unknown[][]): FieldDto[] {
  const idx = columnIndexMap(columns);
  const nameIdx = idx.get("column_name") ?? 0;
  const typeIdx = idx.get("data_type") ?? 1;
  const nullIdx = idx.get("is_nullable") ?? 2;

  const out: FieldDto[] = [];
  for (const row of rows) {
    const name = asNullableString(row[nameIdx]);
    if (!name) continue;
    const dataType = asNullableString(row[typeIdx]) ?? "UNKNOWN";
    const nullable = asBoolean(row[nullIdx], true);
    out.push({ name, data_type: dataType, nullable });
  }
  return out;
}

export function parseTablePropertiesRows(columns: string[], rows: unknown[][]): TablePropertyRow[] {
  const idx = columnIndexMap(columns);
  const keyIdx = idx.get("key") ?? 0;
  const valIdx = idx.get("value") ?? 1;

  const out: TablePropertyRow[] = [];
  for (const row of rows) {
    const key = asNullableString(row[keyIdx]);
    if (!key) continue;
    out.push({
      key,
      value: asNullableString(row[valIdx]) ?? "",
    });
  }
  return out;
}

/**
 * Parse an Iceberg UTC `committed_at` value (`"YYYY-MM-DD HH:MM:SS[.ffffff]"` or ISO 8601)
 * into epoch milliseconds without local-timezone drift.
 */
export function parseIcebergTimestampMs(raw: unknown): number | null {
  if (typeof raw === "number") return Number.isFinite(raw) ? raw : null;
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const m = /^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:?\d{2})?$/i.exec(trimmed);
  if (m) {
    const [, datePart, timePart, frac, tz] = m;
    const msPart = frac ? `.${frac.slice(0, 3).padEnd(3, "0")}` : "";
    const tzPart = tz ?? "Z";
    const parsed = Date.parse(`${datePart}T${timePart}${msPart}${tzPart}`);
    return Number.isFinite(parsed) ? parsed : null;
  }
  const fallback = Date.parse(trimmed);
  return Number.isFinite(fallback) ? fallback : null;
}

export function parseIcebergSnapshotsRows(columns: string[], rows: unknown[][]): IcebergSnapshotRow[] {
  const idx = columnIndexMap(columns);
  const committedIdx = idx.get("committed_at") ?? 0;
  const snapIdx = idx.get("snapshot_id") ?? 1;
  const parentIdx = idx.get("parent_id") ?? 2;
  const opIdx = idx.get("operation") ?? 3;
  const summaryIdx = idx.get("summary") ?? 5;

  const out: IcebergSnapshotRow[] = [];
  for (const row of rows) {
    const rawSnap = row[snapIdx];
    if (rawSnap === null || rawSnap === undefined) continue;
    const snapshotId = String(rawSnap).trim();
    if (!snapshotId) continue;

    const rawParent = row[parentIdx];
    const parentId = rawParent !== null && rawParent !== undefined && String(rawParent).trim() !== ""
      ? String(rawParent).trim()
      : null;

    const rawCommitted = row[committedIdx];
    const committedAt = asNullableString(rawCommitted) ?? "";
    const timestampMs = parseIcebergTimestampMs(rawCommitted);

    const rawSummary = row[summaryIdx];
    const summary: Record<string, string> = {};
    if (rawSummary && typeof rawSummary === "object" && !Array.isArray(rawSummary)) {
      for (const [k, v] of Object.entries(rawSummary as Record<string, unknown>)) {
        if (v !== null && v !== undefined) summary[k] = String(v);
      }
    } else if (typeof rawSummary === "string" && rawSummary.trim().startsWith("{")) {
      try {
        const parsed = JSON.parse(rawSummary) as Record<string, unknown>;
        if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
          for (const [k, v] of Object.entries(parsed)) {
            if (v !== null && v !== undefined) summary[k] = String(v);
          }
        }
      } catch {
        // Ignore malformed summary JSON.
      }
    }

    const opCol = asNullableString(row[opIdx]);
    const operation = opCol ?? summary.operation ?? null;

    out.push({
      snapshotId,
      parentId,
      committedAt,
      timestampMs,
      operation,
      summary,
    });
  }
  return out;
}

export function parseIcebergFilesSummaryRows(
  columns: string[],
  rows: unknown[][],
): Omit<IcebergStorageSummary, "snapshots"> {
  const idx = columnIndexMap(columns);
  const dataFilesIdx = idx.get("data_files") ?? 0;
  const smallFilesIdx = idx.get("small_files") ?? 1;
  const deleteFilesIdx = idx.get("delete_files") ?? 2;
  const dataBytesIdx = idx.get("data_bytes") ?? 3;
  const dataRecordsIdx = idx.get("data_records") ?? 4;

  const first = rows[0] ?? [];
  const dataFiles = Math.max(0, Math.round(asNullableNumber(first[dataFilesIdx]) ?? 0));
  const smallFiles = Math.max(0, Math.round(asNullableNumber(first[smallFilesIdx]) ?? 0));
  const deleteFiles = Math.max(0, Math.round(asNullableNumber(first[deleteFilesIdx]) ?? 0));
  const dataBytes = Math.max(0, Math.round(asNullableNumber(first[dataBytesIdx]) ?? 0));
  const dataRecords = Math.max(0, Math.round(asNullableNumber(first[dataRecordsIdx]) ?? 0));
  const avgFileBytes = dataFiles > 0 ? Math.round(dataBytes / dataFiles) : 0;
  const compactionRecommended = smallFiles >= 2 || deleteFiles > 0;

  return {
    dataFiles,
    smallFiles,
    deleteFiles,
    dataBytes,
    dataRecords,
    avgFileBytes,
    compactionRecommended,
  };
}

/**
 * Parse rows returned by `SUMMARIZE <table>` into typed column profile rows.
 */
export function parseSummarizeRows(
  schema: FieldDto[],
  rows: unknown[][],
): { columns: SummarizeColumnRow[]; rowCount: number | null } {
  const indexByName = new Map<string, number>();
  schema.forEach((f, idx) => indexByName.set(f.name.toLowerCase(), idx));

  const idxOf = (name: string, fallback: number): number => indexByName.get(name) ?? fallback;

  const colNameIdx = idxOf("column_name", 0);
  const colTypeIdx = idxOf("column_type", 1);
  const minIdx = idxOf("min", 2);
  const maxIdx = idxOf("max", 3);
  const uniqueIdx = idxOf("approx_unique", 4);
  const avgIdx = idxOf("avg", 5);
  const stdIdx = idxOf("std", 6);
  const q25Idx = idxOf("q25", 7);
  const q50Idx = idxOf("q50", 8);
  const q75Idx = idxOf("q75", 9);
  const countIdx = idxOf("count", 10);
  const nullPctIdx = idxOf("null_percentage", 11);

  const columns: SummarizeColumnRow[] = [];
  let rowCount: number | null = null;

  for (const row of rows) {
    const columnName = asNullableString(row[colNameIdx]);
    if (columnName === null) continue;
    const count = asNullableNumber(row[countIdx]);
    if (rowCount === null && count !== null) {
      rowCount = count;
    }
    columns.push({
      columnName,
      columnType: asNullableString(row[colTypeIdx]) ?? "UNKNOWN",
      min: asNullableString(row[minIdx]),
      max: asNullableString(row[maxIdx]),
      approxUnique: asNullableNumber(row[uniqueIdx]),
      avg: asNullableNumber(row[avgIdx]),
      std: asNullableNumber(row[stdIdx]),
      q25: asNullableNumber(row[q25Idx]),
      q50: asNullableNumber(row[q50Idx]),
      q75: asNullableNumber(row[q75Idx]),
      count,
      nullPercentage: asNullableNumber(row[nullPctIdx]),
    });
  }

  return { columns, rowCount };
}

/**
 * Parse rows returned by `DESCRIBE <table>` into typed field metadata.
 */
export function parseDescribeRows(schema: FieldDto[], rows: unknown[][]): DescribeColumnRow[] {
  const indexByName = new Map<string, number>();
  schema.forEach((f, idx) => indexByName.set(f.name.toLowerCase(), idx));

  const nameIdx = indexByName.get("column_name") ?? 0;
  const typeIdx = indexByName.get("data_type") ?? 1;
  const nullableIdx = indexByName.get("nullable") ?? 2;
  const partIdx = indexByName.get("partition_key") ?? 3;

  const fields: DescribeColumnRow[] = [];
  for (const row of rows) {
    const name = asNullableString(row[nameIdx]);
    if (!name) continue;
    const rawNullable = row[nullableIdx];
    const nullable =
      typeof rawNullable === "boolean"
        ? rawNullable
        : String(rawNullable ?? "true").toLowerCase() !== "false";
    const rawPart = row[partIdx];
    const partitionKey =
      typeof rawPart === "boolean"
        ? rawPart
        : String(rawPart ?? "false").toLowerCase() === "true";
    fields.push({
      name,
      dataType: asNullableString(row[typeIdx]) ?? "UNKNOWN",
      nullable,
      partitionKey,
    });
  }
  return fields;
}

export interface NumericBoxGeometry {
  min: number;
  max: number;
  q25Pct: number;
  q50Pct: number;
  q75Pct: number;
  avgPct: number | null;
}

/**
 * Compute normalized 0..100 percentages for rendering a numeric quartile box plot
 * from a `SUMMARIZE` row. Returns null for non-numeric or degenerate ranges.
 */
export function computeNumericBoxGeometry(col: SummarizeColumnRow): NumericBoxGeometry | null {
  if (detectConstantColumn(col) !== null) {
    return null;
  }
  const min = asNullableNumber(col.min);
  const max = asNullableNumber(col.max);
  if (min === null || max === null || !Number.isFinite(min) || !Number.isFinite(max)) {
    return null;
  }
  if (col.q25 === null && col.q50 === null && col.q75 === null && col.avg === null) {
    return null;
  }
  const span = max - min;
  if (span <= 0) {
    return null;
  }
  const clampPct = (val: number | null): number => {
    if (val === null || !Number.isFinite(val)) return 50;
    return Math.max(0, Math.min(100, ((val - min) / span) * 100));
  };
  return {
    min,
    max,
    q25Pct: clampPct(col.q25 ?? min),
    q50Pct: clampPct(col.q50 ?? col.avg ?? (min + max) / 2),
    q75Pct: clampPct(col.q75 ?? max),
    avgPct: col.avg !== null ? clampPct(col.avg) : null,
  };
}

export { columnTypeGlyph } from "./format.ts";

/**
 * Build a clean SQL CREATE TABLE / VIEW definition representation from live schema & properties.
 */
export function buildTableDefinitionSql(
  target: Pick<
    TableSummaryTarget,
    "fq" | "relationParts" | "catalogType" | "kind" | "format" | "tableType" | "location" | "partitionBy" | "formatVersion"
  >,
  fields: { name: string; dataType: string; nullable?: boolean; partitionKey?: boolean }[],
  properties?: TablePropertyRow[],
): string {
  const quotedName = quoteRelation(target.fq, target.relationParts);
  const isView = target.tableType?.toUpperCase() === "VIEW" || (target.format ?? target.kind).toLowerCase() === "view";
  if (isView) {
    if (fields.length === 0) {
      return `DESCRIBE ${quotedName};`;
    }
    const cols = fields.map((f) => `  -- ${f.name}: ${f.dataType}`).join("\n");
    return `-- View ${quotedName} (${fields.length} columns)\n${cols}\nSELECT *\nFROM ${quotedName}\nLIMIT 100;`;
  }

  const lines: string[] = [];
  if (fields.length > 0) {
    const colLines = fields.map((f) => {
      const nullSuffix = f.nullable === false ? " NOT NULL" : "";
      return `  ${quoteSingleIdent(f.name)} ${f.dataType}${nullSuffix}`;
    });
    const isTemp = target.tableType?.toUpperCase() === "LOCAL TEMPORARY" || target.kind.toLowerCase() === "temp";
    lines.push(`CREATE ${isTemp ? "TEMP " : ""}TABLE ${quotedName} (`);
    lines.push(colLines.join(",\n"));
    lines.push(")");
  } else {
    lines.push(`-- Schema columns not yet materialized for ${quotedName}`);
    lines.push(`DESCRIBE ${quotedName};`);
    return lines.join("\n");
  }

  const fmtUpper = (target.format ?? target.kind).toUpperCase();
  if (
    fmtUpper &&
    fmtUpper !== "SAMPLE" &&
    fmtUpper !== "MOUNT" &&
    fmtUpper !== "MEMORY" &&
    fmtUpper !== "TEMP" &&
    fmtUpper !== "DIRECTORY" &&
    fmtUpper !== "VIEW"
  ) {
    lines.push(`USING ${fmtUpper}`);
  }
  const genericCasFormats = new Set(["parquet", "goose", "csv", "tsv", "jsonl", "avro"]);
  const isGenericCas =
    (target.catalogType === undefined || target.catalogType === "cas") &&
    genericCasFormats.has((target.format ?? target.kind).toLowerCase());
  const internalPartitionProp = isGenericCas
    ? properties?.find((p) => p.key === "goose.partition_columns")
    : undefined;
  let decodedPartitionProp: string[] | null = null;
  if (internalPartitionProp) {
    try {
      const parsed: unknown = JSON.parse(internalPartitionProp.value);
      if (Array.isArray(parsed) && parsed.every((v): v is string => typeof v === "string" && v.length > 0)) {
        decodedPartitionProp = parsed;
      }
    } catch {
      decodedPartitionProp = null;
    }
  }
  const describedPartitions = fields.filter((f) => f.partitionKey).map((f) => f.name);
  // Prefer ordered partition metadata over unordered DESCRIBE membership flags.
  const derivedPartitions =
    target.partitionBy.length > 0
      ? target.partitionBy
      : decodedPartitionProp && decodedPartitionProp.length > 0
        ? decodedPartitionProp
        : describedPartitions;
  if (derivedPartitions.length > 0) {
    lines.push(`PARTITION BY (${derivedPartitions.map(quoteSingleIdent).join(", ")})`);
  }
  if (target.location) {
    lines.push(`LOCATION ${escapeSqlLiteral(target.location)}`);
  }
  // Suppress internal `goose.partition_columns` only for generic CAS tables when PARTITION BY represents it.
  const suppressInternalPartition =
    isGenericCas &&
    derivedPartitions.length > 0 &&
    (decodedPartitionProp !== null || target.partitionBy.length > 0 || describedPartitions.length > 0);
  const declared =
    properties?.filter((p) => !(suppressInternalPartition && p.key === "goose.partition_columns")) ?? [];
  if (declared.length > 0) {
    const propLines = declared.map((p) => `  ${escapeSqlLiteral(p.key)} = ${escapeSqlLiteral(p.value)}`);
    lines.push(`WITH (\n${propLines.join(",\n")}\n)`);
  }
  if (target.formatVersion != null) {
    lines.push(`-- Iceberg format v${target.formatVersion}`);
  }

  const lastIdx = lines.length - 1;
  if (!lines[lastIdx].startsWith("--")) {
    lines[lastIdx] = `${lines[lastIdx]};`;
  } else if (lastIdx > 0) {
    lines[lastIdx - 1] = `${lines[lastIdx - 1]};`;
  }
  return lines.join("\n");
}
