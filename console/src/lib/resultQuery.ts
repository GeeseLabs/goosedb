import { parseSummarizeRows } from "./tableSummary.ts";
import type {
  ColumnStatsDto,
  FieldDto,
  JobColumnStatsResponse,
  ResultFilterOp,
  ResultFilterSpec,
  ResultSortSpec,
  ResultViewQuery,
} from "../types.ts";

export const RESULT_INPUT_ALIAS = "_result";
const POSITIONAL_TABLE_ALIAS = "_r";

export interface TypedSqlParam {
  type: string;
  value: unknown;
}

export interface BuiltResultQuery {
  sql: string;
  params: Record<string, TypedSqlParam>;
}

/**
 * Quote a single SQL identifier (column name or alias) unconditionally with double quotes.
 * Unlike `quoteIdent`, this never splits on `.` so dotted column names remain one identifier.
 */
export function quoteSqlIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * Escape LIKE / ILIKE wildcards so a user substring matches literally under `ESCAPE '!'`.
 */
export function escapeLikePattern(value: string): string {
  return value.replaceAll("!", "!!").replaceAll("%", "!%").replaceAll("_", "!_");
}

/**
 * Expand plain decimal or scientific-notation numbers (e.g. `1e-3`, `1.2E-4`, `.5`) into
 * exact plain decimal strings compatible with `DECIMAL(<=38, <=38)` typed parameters.
 * Returns null if the string is not a valid decimal or exceeds 38 digits of precision.
 */
export function expandDecimalScientific(raw: string): string | null {
  const trimmed = raw.trim();
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(trimmed);
  if (!match) return null;
  const sign = match[1] === "-" ? "-" : "";
  const intPart = match[2] ?? "0";
  const fracPart = match[3] ?? match[4] ?? "";
  const exp = match[5] !== undefined ? Number(match[5]) : 0;
  if (!Number.isSafeInteger(exp) || Math.abs(exp) > 38) return null;

  let normalized: string;
  if (exp === 0) {
    normalized = fracPart.length > 0 ? `${sign}${intPart}.${fracPart}` : `${sign}${intPart}`;
  } else {
    const digits = intPart + fracPart;
    const dotPos = intPart.length + exp;
    if (dotPos <= 0) {
      normalized = `${sign}0.${"0".repeat(-dotPos)}${digits}`;
    } else if (dotPos >= digits.length) {
      normalized = `${sign}${digits}${"0".repeat(dotPos - digits.length)}`;
    } else {
      normalized = `${sign}${digits.slice(0, dotPos)}.${digits.slice(dotPos)}`;
    }
  }

  const body = normalized.startsWith("-") ? normalized.slice(1) : normalized;
  const [whole, frac = ""] = body.split(".");
  const sigWhole = whole.replace(/^0+/, "").length;
  const totalDigits = Math.max(1, sigWhole + frac.length);
  if (totalDigits > 38 || frac.length > 38) return null;
  return normalized;
}

export function hasActiveResultView(view?: ResultViewQuery | null): view is ResultViewQuery {
  return Boolean(view && (view.sort || (view.filters && view.filters.length > 0)));
}

function needsPositionalAliases(schema: FieldDto[]): boolean {
  const seen = new Set<string>();
  for (const field of schema) {
    if (!field.name || field.name.includes("\0")) return true;
    const key = field.name.toLowerCase();
    if (seen.has(key)) return true;
    seen.add(key);
  }
  return false;
}

function resolveColumnIndex(
  schema: FieldDto[],
  spec: { column_index?: number; column?: string },
  context: string,
): number {
  if (
    typeof spec.column_index === "number" &&
    Number.isInteger(spec.column_index) &&
    spec.column_index >= 0 &&
    spec.column_index < schema.length
  ) {
    return spec.column_index;
  }
  if (spec.column !== undefined) {
    const matches: number[] = [];
    for (let i = 0; i < schema.length; i += 1) {
      if (schema[i].name === spec.column) matches.push(i);
    }
    if (matches.length === 1) return matches[0];
    if (matches.length > 1) {
      throw new Error(`Ambiguous ${context} column "${spec.column}"`);
    }
    throw new Error(`Unknown ${context} column "${spec.column}"`);
  }
  throw new Error(`Invalid ${context} column reference`);
}

function columnRefFor(schema: FieldDto[], idx: number, positional: boolean): string {
  if (positional) {
    return `${POSITIONAL_TABLE_ALIAS}.${quoteSqlIdent(`_c${idx}`)}`;
  }
  return quoteSqlIdent(schema[idx].name);
}

function positionalFromClause(schema: FieldDto[]): { selectList: string; fromClause: string } {
  const aliasNames = schema.map((_, i) => quoteSqlIdent(`_c${i}`));
  const selectList = schema
    .map((field, i) => {
      const outName = field.name && !field.name.includes("\0") ? field.name : `_c${i}`;
      return `${POSITIONAL_TABLE_ALIAS}.${aliasNames[i]} AS ${quoteSqlIdent(outName)}`;
    })
    .join(", ");
  const fromClause = `FROM ${RESULT_INPUT_ALIAS} AS ${POSITIONAL_TABLE_ALIAS}(${aliasNames.join(", ")})`;
  return { selectList, fromClause };
}

function normalizeDataType(rawType: string): string {
  return rawType.trim().toUpperCase();
}

function isStringType(ty: string): boolean {
  return /^(VARCHAR|UTF8|LARGEUTF8|STRING|TEXT|CHAR)(\b|\(|$)/.test(ty);
}

function isBooleanType(ty: string): boolean {
  return ty === "BOOL" || ty === "BOOLEAN";
}

function isSignedIntType(ty: string): boolean {
  return /^(TINYINT|INT8|SMALLINT|INT16|INT|INTEGER|INT32|BIGINT|INT64)$/.test(ty);
}

function isUnsignedIntType(ty: string): boolean {
  return /^(UINT8|UINT16|UINT32|UINT64)$/.test(ty);
}

function isFloatType(ty: string): boolean {
  return /^(REAL|FLOAT|FLOAT4|FLOAT32|DOUBLE|FLOAT8|FLOAT64)$/.test(ty);
}

function isDecimalType(ty: string): boolean {
  return /^(DECIMAL|NUMERIC)(\b|\(|$)/.test(ty);
}

function isDateType(ty: string): boolean {
  return ty === "DATE" || ty === "DATE32";
}

function isTimestampType(ty: string): boolean {
  return /^(TIMESTAMP(\(\d+\))?|TIMESTAMP_MICROS|TIMESTAMPMICROS)$/.test(ty);
}

function isTimestamptzType(ty: string): boolean {
  return /^(TIMESTAMPTZ(\(\d+\))?|TIMESTAMP(\(\d+\))?\s+WITH\s+TIME\s+ZONE)$/.test(ty);
}

function isBinaryType(ty: string): boolean {
  return /^(BINARY|VARBINARY|BLOB|BYTEA)$/.test(ty);
}

const I64_MIN = -(1n << 63n);
const I64_MAX = (1n << 63n) - 1n;
const U64_MAX = (1n << 64n) - 1n;

function buildComparisonParam(rawValue: string, rawType: string): { param: TypedSqlParam; castToVarchar: boolean } {
  const ty = normalizeDataType(rawType);
  if (isStringType(ty)) {
    return { param: { type: "STRING", value: rawValue }, castToVarchar: false };
  }
  const trimmed = rawValue.trim();

  if (isBooleanType(ty)) {
    const lower = trimmed.toLowerCase();
    if (lower === "true" || lower === "t" || lower === "1" || lower === "yes" || lower === "on") {
      return { param: { type: "BOOLEAN", value: true }, castToVarchar: false };
    }
    if (lower === "false" || lower === "f" || lower === "0" || lower === "no" || lower === "off") {
      return { param: { type: "BOOLEAN", value: false }, castToVarchar: false };
    }
    return { param: { type: "BOOLEAN", value: trimmed }, castToVarchar: false };
  }

  if (isSignedIntType(ty) || isUnsignedIntType(ty)) {
    if (/^[+-]?\d+$/.test(trimmed)) {
      const n = BigInt(trimmed);
      if (isUnsignedIntType(ty)) {
        if (n >= 0n && n <= U64_MAX) {
          return { param: { type: "UINT64", value: trimmed }, castToVarchar: false };
        }
        const dec = expandDecimalScientific(trimmed);
        return {
          param: dec !== null ? { type: "DECIMAL", value: dec } : { type: "DOUBLE", value: trimmed },
          castToVarchar: false,
        };
      }
      if (n >= I64_MIN && n <= I64_MAX) {
        return { param: { type: "INT64", value: trimmed }, castToVarchar: false };
      }
      if (n >= 0n && n <= U64_MAX) {
        return { param: { type: "UINT64", value: trimmed }, castToVarchar: false };
      }
      const dec = expandDecimalScientific(trimmed);
      return {
        param: dec !== null ? { type: "DECIMAL", value: dec } : { type: "DOUBLE", value: trimmed },
        castToVarchar: false,
      };
    }
    const dec = expandDecimalScientific(trimmed);
    if (dec !== null) {
      return { param: { type: "DECIMAL", value: dec }, castToVarchar: false };
    }
    if (/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)[eE][+-]?\d+$/.test(trimmed) && Number.isFinite(Number(trimmed))) {
      return { param: { type: "DOUBLE", value: trimmed }, castToVarchar: false };
    }
    return { param: { type: isUnsignedIntType(ty) ? "UINT64" : "INT64", value: trimmed }, castToVarchar: false };
  }

  if (isFloatType(ty)) {
    return { param: { type: "DOUBLE", value: trimmed }, castToVarchar: false };
  }

  if (isDecimalType(ty)) {
    const dec = expandDecimalScientific(trimmed);
    if (dec !== null) {
      return { param: { type: "DECIMAL", value: dec }, castToVarchar: false };
    }
    if (/^[+-]?(?:\d+(?:\.\d*)?|\.\d+)[eE][+-]?\d+$/.test(trimmed) && Number.isFinite(Number(trimmed))) {
      return { param: { type: "DOUBLE", value: trimmed }, castToVarchar: false };
    }
    return { param: { type: "DECIMAL", value: trimmed }, castToVarchar: false };
  }

  if (isDateType(ty)) {
    return { param: { type: "DATE", value: trimmed }, castToVarchar: false };
  }

  if (isTimestampType(ty)) {
    const normalized = /^\d{4}-\d{2}-\d{2}$/.test(trimmed) ? `${trimmed}T00:00:00` : trimmed;
    return { param: { type: "TIMESTAMP", value: normalized }, castToVarchar: false };
  }

  if (isTimestamptzType(ty)) {
    return { param: { type: "TIMESTAMPTZ", value: trimmed }, castToVarchar: false };
  }

  if (isBinaryType(ty)) {
    const normalized = trimmed.startsWith("\\x") || trimmed.startsWith("\\X")
      ? `0x${trimmed.slice(2)}`
      : trimmed;
    return { param: { type: "BINARY", value: normalized }, castToVarchar: false };
  }

  // VARIANT, NULL, or other types: compare textual display form safely.
  return { param: { type: "STRING", value: rawValue }, castToVarchar: true };
}

function comparisonOperator(op: ResultFilterOp): string {
  switch (op) {
    case "eq":
      return "=";
    case "neq":
      return "!=";
    case "gt":
      return ">";
    case "gte":
      return ">=";
    case "lt":
      return "<";
    case "lte":
      return "<=";
    default:
      throw new Error(`Unsupported comparison operator: ${op}`);
  }
}

function buildWhereClauses(
  schema: FieldDto[],
  filters: ResultFilterSpec[],
  positional: boolean,
): { whereSql: string; params: Record<string, TypedSqlParam> } {
  const predicates: string[] = [];
  const params: Record<string, TypedSqlParam> = {};
  let paramIdx = 0;

  for (const filter of filters) {
    const colIdx = resolveColumnIndex(schema, filter, "filter");
    const col = schema[colIdx];
    const colRef = columnRefFor(schema, colIdx, positional);

    if (filter.op === "is_null") {
      predicates.push(`${colRef} IS NULL`);
      continue;
    }
    if (filter.op === "is_not_null") {
      predicates.push(`${colRef} IS NOT NULL`);
      continue;
    }
    if (filter.value === undefined) {
      throw new Error(`Filter on column "${col.name}" requires a value`);
    }

    const pName = `p${paramIdx++}`;
    if (filter.op === "contains") {
      params[pName] = { type: "STRING", value: `%${escapeLikePattern(filter.value)}%` };
      const target = isStringType(normalizeDataType(col.data_type))
        ? colRef
        : `TRY_CAST(${colRef} AS VARCHAR)`;
      predicates.push(`${target} ILIKE $${pName} ESCAPE '!'`);
      continue;
    }

    const sqlOp = comparisonOperator(filter.op);
    const { param, castToVarchar } = buildComparisonParam(filter.value, col.data_type);
    params[pName] = param;
    const lhs = castToVarchar ? `TRY_CAST(${colRef} AS VARCHAR)` : colRef;
    predicates.push(`${lhs} ${sqlOp} $${pName}`);
  }

  return {
    whereSql: predicates.length > 0 ? `WHERE ${predicates.join(" AND ")}` : "",
    params,
  };
}

function buildOrderByClause(schema: FieldDto[], sort: ResultSortSpec, positional: boolean): string {
  const colIdx = resolveColumnIndex(schema, sort, "sort");
  const colRef = columnRefFor(schema, colIdx, positional);
  const dir = sort.direction === "desc" ? "DESC" : "ASC";
  return `ORDER BY ${colRef} ${dir} NULLS LAST`;
}

/**
 * Build a parameterized ScopeQL / SQL query operating over an upstream materialized result
 * bound as `inputs: { _result: jobId }`.
 */
export function buildResultViewQuery(schema: FieldDto[], view: ResultViewQuery): BuiltResultQuery {
  const filters = view.filters ?? [];
  const sort = view.sort ?? null;
  const positional = schema.length > 0 && needsPositionalAliases(schema);
  const { whereSql, params } = buildWhereClauses(schema, filters, positional);
  const orderSql = sort ? buildOrderByClause(schema, sort, positional) : "";

  if (positional) {
    const { selectList, fromClause } = positionalFromClause(schema);
    const parts = [`SELECT ${selectList}`, fromClause];
    if (whereSql) parts.push(whereSql);
    if (orderSql) parts.push(orderSql);
    return { sql: parts.join(" "), params };
  }

  const parts = [`FROM ${RESULT_INPUT_ALIAS}`];
  if (whereSql) parts.push(whereSql);
  if (orderSql) parts.push(orderSql);
  return { sql: parts.join(" "), params };
}

/**
 * Build a parameterized `SUMMARIZE` query over an upstream materialized result bound as
 * `inputs: { _result: jobId }`, optionally restricted by active filters.
 */
export function buildColumnStatsQuery(
  schema: FieldDto[],
  filters?: ResultFilterSpec[],
): BuiltResultQuery {
  const activeFilters = filters ?? [];
  if (activeFilters.length === 0) {
    return { sql: `SUMMARIZE ${RESULT_INPUT_ALIAS}`, params: {} };
  }

  const positional = schema.length > 0 && needsPositionalAliases(schema);
  const { whereSql, params } = buildWhereClauses(schema, activeFilters, positional);

  if (positional) {
    const { selectList, fromClause } = positionalFromClause(schema);
    return {
      sql: `SUMMARIZE SELECT ${selectList} ${fromClause} ${whereSql}`,
      params,
    };
  }

  return {
    sql: `FROM ${RESULT_INPUT_ALIAS} ${whereSql} SUMMARIZE`,
    params,
  };
}

/**
 * Convert rows returned by `SUMMARIZE _result` into the `JobColumnStatsResponse` shape
 * consumed by `ColumnStatsPanel`.
 */
export function summarizeRowsToJobColumnStats(
  summarizeSchema: FieldDto[],
  summarizeRows: unknown[][],
  sourceSchema: FieldDto[],
): JobColumnStatsResponse {
  const parsed = parseSummarizeRows(summarizeSchema, summarizeRows);
  const totalRows = parsed.rowCount ?? 0;

  if (parsed.columns.length === 0 && sourceSchema.length > 0) {
    return {
      total_rows: totalRows,
      columns: sourceSchema.map((f) => ({
        name: f.name,
        data_type: f.data_type,
        non_null: 0,
        null_count: 0,
        null_pct: 0,
        distinct: 0,
        distinct_capped: false,
      })),
    };
  }

  const columns: ColumnStatsDto[] = parsed.columns.map((col, idx) => {
    const count = col.count ?? totalRows;
    const rawNullPct = col.nullPercentage;
    const nullPct = rawNullPct !== null && Number.isFinite(rawNullPct)
      ? Math.max(0, Math.min(100, rawNullPct))
      : 0;
    const nullCount = count > 0 ? Math.min(count, Math.max(0, Math.round((count * nullPct) / 100))) : 0;
    const nonNull = Math.max(0, count - nullCount);

    const dto: ColumnStatsDto = {
      name: sourceSchema[idx]?.name ?? col.columnName,
      data_type: sourceSchema[idx]?.data_type ?? col.columnType,
      non_null: nonNull,
      null_count: nullCount,
      null_pct: nullPct,
      distinct: col.approxUnique !== null ? Math.max(0, Math.round(col.approxUnique)) : 0,
      distinct_capped: false,
    };

    if (col.min !== null) dto.min = col.min;
    if (col.max !== null) dto.max = col.max;
    if (col.avg !== null && Number.isFinite(col.avg)) dto.avg = col.avg;
    if (col.std !== null && Number.isFinite(col.std)) dto.std = col.std;
    if (col.q25 !== null && Number.isFinite(col.q25)) dto.q25 = col.q25;
    if (col.q50 !== null && Number.isFinite(col.q50)) dto.q50 = col.q50;
    if (col.q75 !== null && Number.isFinite(col.q75)) dto.q75 = col.q75;

    return dto;
  });

  return { total_rows: totalRows, columns };
}
