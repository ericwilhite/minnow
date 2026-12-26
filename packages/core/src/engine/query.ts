import {
  identifierSource,
  rememberIdentifierSource,
  copyIdentifierSource,
  entryName,
} from "./identifier-sources.js";
import {
  asLoweredCopy,
  asTransientCopy,
  chargeNode,
  chargeSlotArrays,
  chargeSubtree,
  copyMeterActive,
} from "./copy-meter.js";
import {
  rememberAlwaysIdentity,
  rememberForeignKeyActions,
  type ForeignKeyActionSource,
  type ReferentialSourceAction,
  rememberCatalogDrop,
  builtInCatalogType,
  rememberCatalogDeclarations,
  copyCatalogDeclarations,
  retainCatalogDeclarations,
  SqlTypeModifierError,
  needsTypeAnalysis,
  requireTypeAnalysis,
  rememberTypeModifierError,
  typeModifierError,
  rememberMergeNothingAction,
  rememberIdentityOptionsText,
} from "./catalog-ddl-sources.js";
import {
  rememberJsonCall,
  copyJsonCall,
  jsonCallSource,
  rememberRowOutputName,
  rowOutputName,
  rememberRowField,
  rowFieldSource,
  rememberRowObject,
  rememberRewrite,
} from "./json-call-sources.js";
import { rememberDatePart, copyDatePart, isDatePart } from "./date-part-sources.js";
import {
  sourceLocksRelation,
  strongestRowLock,
  withRowLock,
  withRowLockCtes,
} from "./row-locking.js";
import { rememberSeriesArgumentCount, copySeriesArgumentCount } from "./series-sources.js";
import { copyFrameOffset, rememberFrameOffset } from "./frame-offsets.js";
import {
  mapWindowInputs,
  completeWindowInputs,
  typedWindowShift,
  windowInputsOf,
} from "./window-inputs.js";
import {
  intervalArithmeticSource,
  rememberIntervalArithmeticSource,
  copyIntervalArithmeticSource,
} from "./interval-arithmetic-sources.js";
import { checkedInteger, checkedSum } from "./integer-exactness.js";
import { castSqlValue, datetimeText } from "./sql-casts.js";
import { parseJson } from "../block-format/json-parse.js";
export { datetimeText } from "./sql-casts.js";
import { encodeQueryIdentity } from "./query-identity.js";
import { alreadyExternalResults, copyQueryResultExternalization } from "./result-state.js";
export { copyQueryResultExternalization, markQueryResultExternal } from "./result-state.js";
import {
  civilFromDays,
  copyDate,
  timestampLiteralSources,
  dateIsoString,
  dateMilliseconds,
  daysFromCivil,
  epochDays,
  dateUtcDate,
  dateUtcFullYear,
  dateUtcMonth,
  setDateUtcDate,
  setDateUtcMonth,
} from "../date-value.js";
import type { DatabaseRow } from "./batch-types.js";
import type { ColumnDefault, ColumnGenerated, SqlDomain } from "../storage/types.js";
import type {
  AggregateName,
  BinaryOperator,
  ComparisonOperator,
  CompiledQuery,
  DeclaredNumericTypeName,
  DeclaredTextLength,
  Expression,
  FtsStats,
  JoinPlan,
  Predicate,
  PredicateOperator,
  QueryResult,
  QueryParameter,
  QueryRow,
  QueryValue,
  RecursiveCte,
  RowLocking,
  ScalarFunctionName,
  SelectItem,
  SelectTail,
  SetOperator,
  SharedCte,
  TableSource,
  WindowFrame,
  WindowFrameBound,
  WindowFrameExclusion,
  WindowSpec,
} from "../plan/model.js";
import { DUAL_TABLE, crossJoinPlan } from "../plan/model.js";
import {
  isMinted,
  mint,
  NUL,
  numbered,
  ownName,
  qualifiedOutput,
  setNativeNames,
} from "./minted-names.js";
export type {
  AggregateName,
  BinaryOperator,
  ComparisonOperator,
  CompiledQuery,
  Expression,
  JoinPlan,
  Predicate,
  PredicateOperator,
  QueryResult,
  QueryParameter,
  QueryRow,
  QueryValue,
  RecursiveCte,
  ScalarFunctionName,
  SelectItem,
  SelectTail,
  SetOperator,
  TableSource,
  WindowFrame,
  WindowFrameBound,
  WindowFrameExclusion,
  WindowFunctionName,
  WindowSpec,
} from "../plan/model.js";
import { assertWellFormedString, wellFormedUtf8ByteLength } from "../block-format/unicode.js";
import {
  MAX_SQL_NESTING_DEPTH,
  MAX_SQL_PARAMETERS,
  MAX_SQL_SCALAR_RESULT_CHARACTERS,
  MAX_SQL_TEXT_CHARACTERS,
  MAX_SQL_TOKENS,
} from "./cache-limits.js";
import { SqlCompileError } from "./errors.js";
import { splitRecursiveBody } from "./recursive-cte.js";
import { integerInput, numericTypmodError } from "../numeric-input.js";
import {
  cachedQueryTerms,
  ftsBm25Row,
  FtsStatsAccumulator,
  ftsMatchTruth,
  renderDocumentValue,
  tokenize as ftsTokenize,
  validateFtsQuery,
} from "./fts.js";
import { QueryMemoryContext, type QueryMemoryUsage } from "./memory.js";
import { applyWindowFunctions } from "./windows.js";
export { applyWindowFunctions } from "./windows.js";
import {
  coerceComparisonOperands,
  coercedComparable,
  parseSqlTimestampText,
  stringArgument,
  readUntypedText,
} from "./sql-semantics.js";
import { simpleScalarFunctions } from "./sql-functions.js";
import { simpleScalarFunctionMeta } from "./sql-function-meta.js";
import {
  jsonRowsFunctions,
  jsonRowsSource,
  rowsCondition,
  scalarRowsColumn,
  setRowsDocument,
  takeRowsDocument,
} from "./json-row-sources.js";
import { isNextOperator, jsonOperators, nextFunctions } from "./next-functions.js";
import {
  decodeUnicodeString,
  quoteContinuation,
  EscapeStringError,
  isUnicodeEscapeCharacter,
  scanEscapeString,
} from "./escape-strings.js";
import {
  datetimeArithmeticKind,
  datetimeArithmeticValue,
  type DatetimeOperandKind,
} from "./sql-datetime-arithmetic.js";
import { JsonNumber, parseJsonValue } from "./json-values.js";
import {
  jsonArrowStep,
  jsonAtPath,
  jsonConstructor,
  jsonIsValid,
  parseJsonPath,
  jsonDocumentOf,
} from "./sql-json.js";
import {
  blockHasVolatileOrSequenceCall,
  optimizeNativePlan,
  optimizePlan,
  rewriteBoundCalendarEqualities,
  type OptimizeOptions,
} from "./optimizer.js";
import { separateAliases } from "./alias-scopes.js";
import { rejectRepeatedColumnReferences, sourceNames } from "./repeated-columns.js";
import {
  compareSqlValues as compareValues,
  compileLikePattern,
  compileSimilarPattern,
  encodeSqlEqualityValue,
  roundSqlNumber,
} from "./sql-semantics.js";
import {
  arrayDomainText,
  arrayDomainValue,
  intervalDomainCompare,
  intervalDomainFromParts,
  intervalDomainParts,
  intervalTextMonthsAndMilliseconds,
  boundedJsonText,
  collatedDomainValue,
  concatenatedSqlValue,
  dateDomainValue,
  exactNumericAsNumber,
  computedNumber,
  exactNumericBinary,
  exactNumericLiteral,
  decimalScaleOfNumber,
  exactNumericRounded,
  exactNumericUnary,
  exactNumericValue,
  externalSqlDomainColumnValue,
  externalSqlDomainValue,
  externalSqlTextValue,
  intervalDomainValue,
  temporalDomainPart,
  isDateDomainValue,
  isExactNumeric,
  isSqlDomainValue,
  normalizeSqlDomainValue,
  preservedJsonDomainValue,
  protectedSqlTextValue,
  timeDomainValue,
} from "./sql-domains.js";
import {
  columnarTableFromRows,
  prepareVectorQuery,
  type ColumnarTable,
  type AsyncQueryExecutionOptions,
  type QueryBatchExecutionOptions,
  type PreparedVectorQuery,
} from "./vector.js";

/** Domain metadata for an execution path that has no catalog-backed type information. */
export function unknownColumnDomains(columns: readonly string[]): null[] {
  return columns.map(() => null);
}

function withColumnDomains(
  result: QueryResult,
  domains?: ReadonlyArray<SqlDomain | null>,
): QueryResult {
  const columnDomains = domains ?? unknownColumnDomains(result.columns);
  if (columnDomains.length !== result.columns.length) {
    throw new TypeError(
      `Query result column domains must align with the result columns (${String(columnDomains.length)} domains for ${String(result.columns.length)} columns)`,
    );
  }
  return { ...result, columnDomains: [...columnDomains] };
}

export interface PreparedQuery {
  readonly sql: string;
  readonly tables: string[];
  /**
   * Current retained and high-water byte counts for the documented modeled query-memory scope.
   * Result-construction bytes affect the peak but transfer out of the context when execute returns.
   */
  readonly memoryUsage: QueryMemoryUsage;
  execute(): QueryResult;
  executeAsync(options?: AsyncQueryExecutionOptions): Promise<QueryResult>;
  executeBatches(
    options: QueryBatchExecutionOptions,
    consume: (batch: QueryResult) => void | Promise<void>,
  ): Promise<readonly string[]>;
  close(): void;
}

export interface QueryExecutionOptions {
  /**
   * Bounds the modeled vector, row-index, group/result payload, and ordering buffers. This is not a
   * total JavaScript heap limit; input preparation, container/allocator overhead, and returned-result
   * lifetime are excluded. The schema-less empty-table row adapter rejects configured budgets;
   * MinnowDatabase retains catalog types and does not use that fallback.
   */
  readonly executionMemoryBudgetBytes?: number;
}

export const scalarFunctionNames: ReadonlySet<string> = new Set([
  "ROUND",
  "COALESCE",
  "DATE_TRUNC",
  "DATE_ADD",
  "UPPER",
  "LOWER",
  "LENGTH",
  "ABS",
  "TRIM",
  "LTRIM",
  "RTRIM",
  "SUBSTR",
  "REPLACE",
  "INSTR",
  "NULLIF",
  "GREATEST",
  "LEAST",
  "FLOOR",
  "CEIL",
  "MOD",
  "POWER",
  "SQRT",
  "EXTRACT",
  "CAST",
  "OCTET_LENGTH",
  "LPAD",
  "RPAD",
  "OVERLAY",
  "CURRENT_DATE",
  "CURRENT_TIMESTAMP",
  "LOCALTIME",
  "GROUPING",
  "JSON_VALUE",
  "JSON_QUERY",
  "JSON_EXISTS",
  "JSON_OBJECT",
  "JSON_ARRAY",
  "TO_JSON",
  "IS_JSON",
  "ARRAY",
  "MINNOW_ARRAY_AT",
  "MINNOW_ARRAY_CAST",
  "MINNOW_ARRAY_FROM_JSON",
  "MINNOW_ARRAY_ELEMENT",
  "MINNOW_JSON_GET",
  "MINNOW_JSON_GET_TEXT",
  "MINNOW_TUPLE_KEY",
  "MINNOW_COLLATE",
  "NEXTVAL",
  "CURRVAL",
  "RANDOM",
  "GEN_RANDOM_UUID",
  ...(Array.from(simpleScalarFunctionMeta.keys()) as ScalarFunctionName[]),
] satisfies ScalarFunctionName[]);

/** Functions whose answer can change without any catalog or input-row change. */
export const volatileScalarFunctionNames: ReadonlySet<string> = new Set([
  "RANDOM",
  "GEN_RANDOM_UUID",
]);

/**
 * The niladic datetime functions (F051-06/07/08). Their value is the statement's own clock
 * reading, so they are resolved once per execution rather than evaluated per row: every row of
 * one statement sees one instant, both executors agree, and constant folding leaves them alone.
 */
export const statementDatetimeNames: ReadonlySet<string> = new Set([
  "CURRENT_DATE",
  "CURRENT_TIMESTAMP",
  "LOCALTIME",
]);

/**
 * The spellings that reach those three. Every datetime the engine stores is an instant in UTC
 * and there is no session time zone, so LOCALTIMESTAMP and CURRENT_TIMESTAMP name one value,
 * as do LOCALTIME and CURRENT_TIME.
 */
/** Standard function spellings that share one canonical plan name. */
const functionSpellings: ReadonlyMap<string, string> = new Map([
  ["SUBSTRING", "SUBSTR"],
  // Shipped alias; native compilation keeps DATE_PART provenance for its float8 result.
  ["DATE_PART", "EXTRACT"],
  ["CEILING", "CEIL"],
  ["CHAR_LENGTH", "LENGTH"],
  ["CHARACTER_LENGTH", "LENGTH"],
  ["POW", "POWER"],
  // PostgreSQL's JSON spellings of the standard constructors and aggregate. jsonb and json
  // produce the same document text here, so both prefixes name one function.
  ["ARRAY_AGG", "JSON_ARRAYAGG"],
  ["JSON_AGG", "JSON_ARRAYAGG"],
  ["JSONB_AGG", "JSON_ARRAYAGG"],
  ["JSON_BUILD_ARRAY", "JSON_ARRAY"],
  ["JSONB_BUILD_ARRAY", "JSON_ARRAY"],
  ["TO_JSONB", "TO_JSON"],
  ["ROW_TO_JSON", "TO_JSON"],
]);

const statementDatetimeAliases: ReadonlyMap<string, string> = new Map([
  ["CURRENT_DATE", "CURRENT_DATE"],
  ["CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP"],
  ["LOCALTIMESTAMP", "CURRENT_TIMESTAMP"],
  // PostgreSQL's now() is transaction_timestamp(): one reading per statement, like the rest.
  ["NOW", "CURRENT_TIMESTAMP"],
  ["TRANSACTION_TIMESTAMP", "CURRENT_TIMESTAMP"],
  ["STATEMENT_TIMESTAMP", "CURRENT_TIMESTAMP"],
  // clock_timestamp() advances within a statement in PostgreSQL; here a statement is one instant.
  ["CLOCK_TIMESTAMP", "CURRENT_TIMESTAMP"],
  ["CURRENT_TIME", "LOCALTIME"],
  ["LOCALTIME", "LOCALTIME"],
]);

/** The clock words PostgreSQL reserves, which are read without parentheses. */
const reservedClock = /^(?:CURRENT_|LOCALTIME)/u;

export function isScalarFunctionName(
  name: AggregateName | ScalarFunctionName,
): name is ScalarFunctionName {
  return scalarFunctionNames.has(name);
}

/**
 * TRIM's shared body (E021-09, T056). The trim characters default to a single space and are
 * removed as a whole repeated unit, not as a set: `TRIM(LEADING 'ab' FROM 'ababc')` is `'c'`.
 * PostgreSQL reads a multi-character argument as a set instead, which is why the conformance
 * harness diffs single-character trims against both oracles and this form against neither.
 */
function trimEnds(
  name: string,
  value: unknown,
  characters: unknown,
  side: "leading" | "trailing" | "both",
): unknown {
  if (characters === null) return null;
  const text = stringArgument(name, value);
  const unit = characters === undefined ? " " : stringArgument(name, characters);
  if (unit.length === 0) return text;
  let start = 0;
  let end = text.length;
  if (side !== "trailing") {
    while (start + unit.length <= end && text.startsWith(unit, start)) start += unit.length;
  }
  if (side !== "leading") {
    while (end - unit.length >= start && text.startsWith(unit, end - unit.length)) {
      end -= unit.length;
    }
  }
  return protectedSqlTextValue(text.slice(start, end));
}

/**
 * Evaluates one scalar function over already-evaluated argument values. Every executor calls
 * through here, so a function behaves identically in the row executor, the vectorized executor,
 * and constant folding. COALESCE is not handled here — it short-circuits, so each call site
 * evaluates it lazily. A NULL first argument returns NULL (SQL scalar semantics); LENGTH and
 * SUBSTR count characters, not UTF-16 units, matching SQLite and PostgreSQL.
 */
export function scalarFunctionValue(
  name: Exclude<ScalarFunctionName, "COALESCE">,
  values: readonly unknown[],
  displayScales?: ReadonlyArray<number | null>,
): unknown {
  return scalarFunctionEvaluator(name)(
    displayScales === undefined
      ? values
      : values.map((value, index) =>
          displayScales[index] === null || displayScales[index] === undefined
            ? value
            : externalSqlDomainColumnValue(value, { kind: "numeric", scale: displayScales[index] }),
        ),
  );
}

export type ScalarFunctionEvaluator = (values: readonly unknown[]) => unknown;

const scalarFunctionEvaluators = new Map<string, ScalarFunctionEvaluator>();

/**
 * The evaluator for one function name, resolved once. A call site that keeps the evaluator
 * skips the name dispatch on every row; the registry functions and the hottest built-ins get
 * a closure of their own, everything else a closure over the general dispatch.
 */
export function scalarFunctionEvaluator(
  name: Exclude<ScalarFunctionName, "COALESCE">,
): ScalarFunctionEvaluator {
  let evaluator = scalarFunctionEvaluators.get(name);
  if (evaluator === undefined) {
    evaluator = buildScalarFunctionEvaluator(name);
    scalarFunctionEvaluators.set(name, evaluator);
  }
  return evaluator;
}

function anyNull(values: readonly unknown[]): boolean {
  for (const value of values) if (value === null || value === undefined) return true;
  return false;
}

function buildScalarFunctionEvaluator(
  name: Exclude<ScalarFunctionName, "COALESCE">,
): ScalarFunctionEvaluator {
  const simple = simpleScalarFunctions.get(name);
  if (simple !== undefined) {
    return simple.nullOnNull === false
      ? simple.evaluate
      : (values) => (anyNull(values) ? null : simple.evaluate(values));
  }
  // The specialised closures below repeat the general dispatch's rules for their name: a NULL
  // first argument is NULL, then the case body. Names are disjoint, so the earlier name checks
  // in scalarFunctionValueGeneric can never claim one of these.
  switch (name) {
    case "DATE_TRUNC":
      return (values) => dateTruncValue(values[0], values[1]);
    case "EXTRACT":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        return extractDatePart(typeof first === "string" ? first : "", values[1]);
      };
    case "ROUND":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        if (values.length > 1 && (values[1] === null || values[1] === undefined)) return null;
        const digits = values.length > 1 ? numeric(values[1]) : 0;
        if (isExactNumeric(first) && Number.isInteger(digits)) {
          return exactNumericRounded(first, digits, "round");
        }
        return roundSqlNumber(numeric(first), digits);
      };
    case "FLOOR":
    case "CEIL":
    case "ABS":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        if (isExactNumeric(first)) return exactNumericUnary(name, first);
        const operand = numeric(first);
        return name === "FLOOR"
          ? Math.floor(operand)
          : name === "CEIL"
            ? Math.ceil(operand)
            : Math.abs(operand);
      };
    case "UPPER":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        const source = stringArgument("UPPER", first);
        assertScalarInputLength(source, "UPPER input");
        return boundedScalarResult(source.toUpperCase(), "UPPER result");
      };
    case "LOWER":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        const source = stringArgument("LOWER", first);
        assertScalarInputLength(source, "LOWER input");
        return boundedScalarResult(source.toLowerCase(), "LOWER result");
      };
    case "LENGTH":
      return (values) => {
        const first = values[0];
        if (first === null || first === undefined) return null;
        return codePointLength(stringArgument("LENGTH", first));
      };
    default:
      return (values) => scalarFunctionValueGeneric(name, values);
  }
}

function scalarFunctionValueGeneric(
  name: Exclude<ScalarFunctionName, "COALESCE">,
  values: readonly unknown[],
): unknown {
  if (name === "GROUPING") {
    // T433. The grouping-sets desugar knows which columns each member aggregates away and
    // replaces every GROUPING call with its constant; reaching here means there was no
    // GROUP BY ROLLUP/CUBE/GROUPING SETS to answer it.
    throw new TypeError("GROUPING requires GROUP BY ROLLUP, CUBE, or GROUPING SETS");
  }
  if (statementDatetimeNames.has(name)) {
    // Resolution happens once per execution, before any executor sees the plan. Reaching here
    // means a call survived that pass, which would silently give one statement two clocks.
    throw new TypeError(`${name} must be resolved before execution`);
  }
  if (name === "RANDOM") return Math.random();
  if (name === "GEN_RANDOM_UUID") return globalThis.crypto.randomUUID();
  if (name === "DATE_TRUNC") return dateTruncValue(values[0], values[1]);
  if (name === "DATE_ADD") return dateAddValue(values[0], values[1], values[2]);
  if (name === "GREATEST" || name === "LEAST") {
    // NULL arguments are ignored, matching PostgreSQL; all-NULL yields NULL.
    let best: unknown;
    for (const value of values) {
      if (value === null || value === undefined) continue;
      if (
        best === undefined ||
        (name === "GREATEST" ? compareValues(value, best) > 0 : compareValues(value, best) < 0)
      ) {
        best = value;
      }
    }
    return best ?? null;
  }
  if (name === "JSON_ARRAY" || name === "JSON_OBJECT") {
    // These build from every argument, so a NULL first one is data, not an early exit.
    return jsonConstructor(name, values);
  }
  if (name === "ARRAY") return arrayDomainValue(values);
  if (name === "MINNOW_ARRAY_ELEMENT") {
    const value = externalSqlDomainValue(values[0]);
    return typeof value === "string" ? protectedSqlTextValue(value) : value;
  }
  if (name === "MINNOW_ARRAY_FROM_JSON") {
    if (values[0] === null) return null;
    return normalizeSqlDomainValue(
      { kind: "array", element: "TEXT" },
      externalSqlDomainValue(values[0]),
    );
  }
  if (name === "MINNOW_ARRAY_AT") {
    if (values[0] === null || values[1] === null) return null;
    const source = externalSqlDomainValue(values[0]);
    const index = values[1];
    if (typeof source !== "string" || typeof index !== "number" || !Number.isSafeInteger(index))
      throw new TypeError("Array subscripts require an array and an integer position");
    const array: unknown = parseJson(source);
    if (!Array.isArray(array)) throw new TypeError("Array subscripts require an array");
    const selected: unknown = array[index - 1] ?? null;
    if (typeof selected === "string") return protectedSqlTextValue(selected);
    if (selected === null || typeof selected === "number" || typeof selected === "boolean")
      return selected;
    throw new TypeError("Array subscripts currently require one-dimensional scalar arrays");
  }
  if (name === "MINNOW_COLLATE") return collatedDomainValue(values[0], values[1]);
  if (name === "NEXTVAL" || name === "CURRVAL") {
    throw new TypeError(`${name} must be resolved by the database catalog`);
  }
  const simple = simpleScalarFunctions.get(name);
  if (simple !== undefined) {
    if (
      simple.nullOnNull !== false &&
      values.some((value) => value === null || value === undefined)
    ) {
      return null;
    }
    return simple.evaluate(values);
  }
  if (name === "MINNOW_TUPLE_KEY") {
    // SQL equality cannot match a tuple containing NULL. JSON stringification of the tagged
    // scalar equality encodings is prefix-free and keeps strings, numbers, booleans, and
    // datetimes distinct, so the ordinary single-key hash join can safely carry a composite.
    if (values.some((value) => value === null || value === undefined)) return null;
    return boundedJsonText(values.map(encodeSqlEqualityValue), false, "Composite key");
  }
  const first = values[0];
  if (first === null || first === undefined) return null;
  switch (name) {
    case "NULLIF": {
      const other = values[1];
      if (other === null || other === undefined) return first;
      return comparable(first) === comparable(other) ? null : first;
    }
    case "FLOOR":
      return isExactNumeric(first) ? exactNumericUnary("FLOOR", first) : Math.floor(numeric(first));
    case "CEIL":
      return isExactNumeric(first) ? exactNumericUnary("CEIL", first) : Math.ceil(numeric(first));
    case "MOD": {
      if (values[1] === null || values[1] === undefined) return null;
      // An exact NUMERIC operand keeps the remainder exact, with the dividend's sign as in
      // PostgreSQL; a zero divisor is NULL on both paths.
      const exact = exactNumericBinary("%", first, values[1]);
      if (exact !== undefined) return exact;
      const divisor = numeric(values[1]);
      return divisor === 0 ? null : computedNumber(numeric(first) % divisor);
    }
    case "POWER": {
      if (values[1] === null || values[1] === undefined) return null;
      const raised = numeric(first) ** numeric(values[1]);
      if (!Number.isFinite(raised)) throw new TypeError("POWER produced a non-finite number");
      return raised;
    }
    case "SQRT": {
      const operand = numeric(first);
      if (operand < 0) throw new TypeError("SQRT requires a non-negative number");
      return Math.sqrt(operand);
    }
    case "LTRIM":
      return trimEnds("LTRIM", first, values[1], "leading");
    case "RTRIM":
      return trimEnds("RTRIM", first, values[1], "trailing");
    case "REPLACE": {
      if (values[1] === null || values[1] === undefined) return null;
      if (values[2] === null || values[2] === undefined) return null;
      const source = stringArgument("REPLACE", first);
      const search = stringArgument("REPLACE", values[1]);
      const replacement = stringArgument("REPLACE", values[2]);
      assertScalarInputLength(source, "REPLACE source");
      assertScalarInputLength(search, "REPLACE search text");
      assertScalarInputLength(replacement, "REPLACE replacement text");
      if (search === "") return source;
      assertReplacementResultLength(source, search, replacement);
      return protectedSqlTextValue(source.split(search).join(replacement));
    }
    case "INSTR": {
      if (values[1] === null || values[1] === undefined) return null;
      const haystack = stringArgument("INSTR", first);
      const needle = stringArgument("INSTR", values[1]);
      const index = haystack.indexOf(needle);
      // 1-based character position, 0 when absent, counting codepoints like LENGTH.
      return index === -1 ? 0 : codePointLength(haystack, index) + 1;
    }
    case "EXTRACT":
      return extractDatePart(typeof first === "string" ? first : "", values[1]);
    case "ROUND": {
      if (values.length > 1 && (values[1] === null || values[1] === undefined)) return null;
      const digits = values.length > 1 ? numeric(values[1]) : 0;
      // An exact NUMERIC rounds exactly, to the requested scale (negative digits round left of
      // the point), half away from zero as PostgreSQL's numeric ROUND does; a double takes the
      // float path.
      if (isExactNumeric(first) && Number.isInteger(digits)) {
        return exactNumericRounded(first, digits, "round");
      }
      return roundSqlNumber(numeric(first), digits);
    }
    case "ABS":
      return isExactNumeric(first) ? exactNumericUnary("ABS", first) : Math.abs(numeric(first));
    case "UPPER": {
      const source = stringArgument("UPPER", first);
      assertScalarInputLength(source, "UPPER input");
      return boundedScalarResult(source.toUpperCase(), "UPPER result");
    }
    case "LOWER": {
      const source = stringArgument("LOWER", first);
      assertScalarInputLength(source, "LOWER input");
      return boundedScalarResult(source.toLowerCase(), "LOWER result");
    }
    case "TRIM":
      // SQL TRIM removes spaces, not general whitespace.
      return trimEnds("TRIM", first, values[1], "both");
    case "LENGTH":
      return codePointLength(stringArgument("LENGTH", first));
    case "OCTET_LENGTH":
      return wellFormedUtf8ByteLength(stringArgument("OCTET_LENGTH", first), "OCTET_LENGTH input");
    case "IS_JSON": {
      const kind = values[1];
      return jsonIsValid(first, typeof kind === "string" ? kind : "value");
    }
    case "JSON_EXISTS":
      return jsonAtPath(first, values[1], "JSON_EXISTS").found;
    case "JSON_VALUE": {
      const found = jsonAtPath(first, values[1], "JSON_VALUE");
      if (!found.found) return null;
      const value = found.value;
      // A scalar comes back as itself; an object or array has no scalar value to give.
      if (value === null) return null;
      if (typeof value === "object" && !(value instanceof JsonNumber)) return null;
      return protectedSqlTextValue(
        typeof value === "string" ? value : boundedJsonText(value, false),
      );
    }
    case "JSON_QUERY": {
      const found = jsonAtPath(first, values[1], "JSON_QUERY");
      if (!found.found || found.value === undefined) return null;
      // JSON_QUERY returns JSON text, so a selected string keeps its quotes.
      return preservedJsonDomainValue(boundedJsonText(found.value, false));
    }
    case "TO_JSON":
      // A SQL NULL is a JSON null document, as PostgreSQL's to_json(NULL) is.
      return preservedJsonDomainValue(jsonDocumentOf(first));
    case "MINNOW_JSON_GET": {
      if (values[1] === null || values[1] === undefined) return null;
      const found = jsonArrowStep(first, values[1], "->");
      if (!found.found) return null;
      // -> returns a JSON value: a selected string keeps its quotes, a JSON null is the
      // one-character document "null" rather than SQL NULL, exactly as PostgreSQL has it.
      return preservedJsonDomainValue(boundedJsonText(found.value, false));
    }
    case "MINNOW_JSON_GET_TEXT": {
      if (values[1] === null || values[1] === undefined) return null;
      const found = jsonArrowStep(first, values[1], "->>");
      // ->> returns text: strings unquoted, other scalars as their JSON rendering, objects
      // and arrays serialized, and a JSON null as SQL NULL.
      if (!found.found || found.value === null || found.value === undefined) return null;
      const value = found.value;
      return protectedSqlTextValue(
        typeof value === "string" ? value : boundedJsonText(value, false),
      );
    }

    case "LPAD":
    case "RPAD": {
      if (values[1] === null || values[1] === undefined) return null;
      const width = numeric(values[1]);
      if (!Number.isInteger(width) || width < 0) {
        throw new TypeError(`${name} length must be a non-negative integer`);
      }
      if (width > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
        throw new RangeError(
          `${name} result exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`,
        );
      }
      const source = stringArgument(name, first);
      const text = codePointPrefix(source, width);
      if (text.count >= width) return boundedScalarResult(text.text, `${name} result`);
      let fill = " ";
      if (values.length > 2) {
        if (values[2] === null || values[2] === undefined) return null;
        fill = stringArgument(name, values[2]);
      }
      // An empty fill cannot pad, so the value passes through, matching PostgreSQL.
      const padding = repeatedCodePointPrefix(fill, width - text.count);
      if (padding === "") return protectedSqlTextValue(text.text);
      return boundedScalarResult(
        name === "LPAD" ? padding + text.text : text.text + padding,
        `${name} result`,
      );
    }
    case "OVERLAY": {
      // OVERLAY(s PLACING r FROM start [FOR length]) replaces `length` characters of `s`
      // starting at `start` with `r`; the default length is the replacement's own.
      for (const index of [1, 2, 3]) {
        if (index < values.length && (values[index] === null || values[index] === undefined)) {
          return null;
        }
      }
      const sourceText = stringArgument("OVERLAY", first);
      const replacementText = stringArgument("OVERLAY", values[1]);
      assertScalarInputLength(sourceText, "OVERLAY source");
      assertScalarInputLength(replacementText, "OVERLAY replacement");
      const text = Array.from(sourceText);
      const replacement = Array.from(replacementText);
      const start = numeric(values[2]);
      if (!Number.isInteger(start) || start < 1) {
        throw new TypeError("OVERLAY start must be a positive integer");
      }
      const span = values.length > 3 ? numeric(values[3]) : replacement.length;
      if (!Number.isInteger(span) || span < 0) {
        throw new TypeError("OVERLAY length must be a non-negative integer");
      }
      return boundedScalarResult(
        [
          ...text.slice(0, start - 1),
          ...replacement,
          ...text.slice(Math.min(start - 1 + span, text.length)),
        ].join(""),
        "OVERLAY result",
      );
    }
    case "CAST":
      return castSqlValue(first, typeof values[1] === "string" ? values[1] : "");
    case "SUBSTR": {
      // PostgreSQL SUBSTRING returns the characters whose positions fall in both the requested
      // window and the string, so a start before 1 shortens the result instead of shifting it,
      // and a window entirely off the string is empty rather than an error.
      const source = stringArgument("SUBSTR", first);
      if (values[1] === null || values[1] === undefined) return null;
      const start = numeric(values[1]);
      if (!Number.isInteger(start)) throw new TypeError("SUBSTR start must be an integer");
      let until = Number.POSITIVE_INFINITY;
      if (values.length > 2) {
        if (values[2] === null || values[2] === undefined) return null;
        const length = numeric(values[2]);
        if (!Number.isInteger(length) || length < 0) {
          throw new TypeError("SUBSTR length must be a non-negative integer");
        }
        until = start + length;
      }
      const from = Math.max(start, 1);
      if (until <= from) return "";
      return boundedScalarResult(codePointSlice(source, from - 1, until - 1), "SUBSTR result");
    }
  }
}

function assertScalarInputLength(value: string, label: string): void {
  if (value.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
}

function boundedScalarResult(value: string, label: string): string {
  if (value.length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(`${label} exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`);
  }
  return protectedSqlTextValue(value);
}

function codePointLength(value: string, end = value.length): number {
  let count = 0;
  for (let index = 0; index < end; index += 1) {
    const first = value.charCodeAt(index);
    if (first >= 0xd800 && first <= 0xdbff && index + 1 < end) {
      const second = value.charCodeAt(index + 1);
      if (second >= 0xdc00 && second <= 0xdfff) index += 1;
    }
    count += 1;
  }
  return count;
}

function codePointPrefix(value: string, count: number): { text: string; count: number } {
  let index = 0;
  let found = 0;
  while (index < value.length && found < count) {
    const first = value.charCodeAt(index);
    index +=
      first >= 0xd800 &&
      first <= 0xdbff &&
      index + 1 < value.length &&
      value.charCodeAt(index + 1) >= 0xdc00 &&
      value.charCodeAt(index + 1) <= 0xdfff
        ? 2
        : 1;
    found += 1;
  }
  return { text: value.slice(0, index), count: found };
}

function repeatedCodePointPrefix(value: string, count: number): string {
  if (count <= 0 || value.length === 0) return "";
  const first = codePointPrefix(value, count);
  if (first.count >= count) return first.text;
  const copies = Math.floor(count / first.count);
  const remainder = count % first.count;
  return first.text.repeat(copies) + codePointPrefix(first.text, remainder).text;
}

function codePointSlice(value: string, from: number, to: number): string {
  let codePoint = 0;
  let index = 0;
  let start = value.length;
  let end = value.length;
  while (index < value.length) {
    if (codePoint === from) start = index;
    if (codePoint === to) {
      end = index;
      break;
    }
    const first = value.charCodeAt(index);
    index +=
      first >= 0xd800 &&
      first <= 0xdbff &&
      index + 1 < value.length &&
      value.charCodeAt(index + 1) >= 0xdc00 &&
      value.charCodeAt(index + 1) <= 0xdfff
        ? 2
        : 1;
    codePoint += 1;
  }
  if (codePoint < from) return "";
  if (to === Number.POSITIVE_INFINITY) end = value.length;
  const length = end - start;
  if (length > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(
      `SUBSTR result exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`,
    );
  }
  return value.slice(start, end);
}

function assertReplacementResultLength(source: string, search: string, replacement: string): void {
  let matches = 0;
  let from = 0;
  for (;;) {
    const index = source.indexOf(search, from);
    if (index < 0) break;
    matches += 1;
    from = index + search.length;
  }
  const resultLength = source.length + matches * (replacement.length - search.length);
  if (!Number.isSafeInteger(resultLength) || resultLength > MAX_SQL_SCALAR_RESULT_CHARACTERS) {
    throw new RangeError(
      `REPLACE result exceeds ${String(MAX_SQL_SCALAR_RESULT_CHARACTERS)} characters`,
    );
  }
}

const dateTruncUnits: ReadonlySet<string> = new Set([
  "year",
  "quarter",
  "month",
  "week",
  "day",
  "hour",
  "minute",
  "second",
]);

/**
 * `INTERVAL '1 month'`, `INTERVAL '2 years 3 days'`, `INTERVAL '1 day 02:00:00'`: the INTERVAL
 * column's own input reading. Months are kept apart from milliseconds rather than converted,
 * because a month is not a fixed number of them: adding one to January 31 has to land on the
 * end of February, which only calendar arithmetic can do.
 */
function intervalLiteral(text: string): { months: number; milliseconds: number } {
  return intervalTextMonthsAndMilliseconds(text);
}

/**
 * A datetime shifted by a calendar interval: whole months first, then milliseconds. A day that
 * does not exist in the target month clamps to that month's last day, which is what both SQLite
 * and PostgreSQL do with 31 January plus a month.
 */
function dateAddValue(
  value: unknown,
  months: unknown,
  milliseconds: unknown,
): Date | string | null {
  if (value === null || value === undefined) return null;
  const calendarDate = isDateDomainValue(value);
  const external = externalSqlDomainValue(value);
  const input =
    value instanceof Date
      ? value
      : calendarDate && typeof external === "string"
        ? new Date(`${external}T00:00:00.000Z`)
        : undefined;
  if (input === undefined) throw new TypeError("Date arithmetic requires a date or datetime value");
  const monthCount = Number(months ?? 0);
  const millisecondCount = Number(milliseconds ?? 0);
  const shifted = copyDate(input);
  if (monthCount !== 0) {
    const day = dateUtcDate(shifted);
    setDateUtcDate(shifted, 1);
    setDateUtcMonth(shifted, dateUtcMonth(shifted) + monthCount);
    const lastDay = new Date(Date.UTC(dateUtcFullYear(shifted), dateUtcMonth(shifted) + 1, 0));
    setDateUtcDate(shifted, Math.min(day, dateUtcDate(lastDay)));
  }
  const result = new Date(dateMilliseconds(shifted) + millisecondCount);
  return result;
}

/**
 * Truncates a datetime to the start of the given unit, in UTC — the engine stores and
 * compares datetimes by instant and has no session time zone. Weeks start on Monday,
 * matching Postgres.
 */
export function dateTruncValue(unit: unknown, value: unknown): Date | null {
  if (typeof unit !== "string" || !dateTruncUnits.has(unit.toLowerCase())) {
    throw new TypeError(
      "DATE_TRUNC requires a unit of year, quarter, month, week, day, hour, minute, or second",
    );
  }
  if (value === null || value === undefined) return null;
  const external = externalSqlDomainValue(value);
  const milliseconds =
    value instanceof Date
      ? dateMilliseconds(value)
      : isDateDomainValue(value) && typeof external === "string"
        ? Date.parse(`${external}T00:00:00.000Z`)
        : undefined;
  if (milliseconds === undefined)
    throw new TypeError("DATE_TRUNC requires a date or datetime value");
  if (!Number.isFinite(milliseconds)) return new Date(Number.NaN);
  // Everything is UTC arithmetic on the epoch value: no Date is built until the answer, and the
  // calendar fields come from the civil-date conversion rather than intrinsic getters.
  const normalized = unit.toLowerCase();
  const day = 86_400_000;
  if (normalized === "second") return new Date(Math.floor(milliseconds / 1000) * 1000);
  if (normalized === "minute") return new Date(Math.floor(milliseconds / 60_000) * 60_000);
  if (normalized === "hour") return new Date(Math.floor(milliseconds / 3_600_000) * 3_600_000);
  const days = epochDays(milliseconds);
  if (normalized === "day") return new Date(days * day);
  if (normalized === "week") {
    // 1970-01-01 was a Thursday; weeks start on Monday.
    const weekday = (((days + 3) % 7) + 7) % 7;
    return new Date((days - weekday) * day);
  }
  const [year, month] = civilFromDays(days);
  if (normalized === "month") return new Date(daysFromCivil(year, month, 1) * day);
  if (normalized === "quarter") {
    return new Date(daysFromCivil(year, Math.floor(month / 3) * 3, 1) * day);
  }
  return new Date(daysFromCivil(year, 0, 1) * day);
}

/** The output column type of one window: rankings and most aggregates count, MIN/MAX carry. */
export function windowOutputType(
  window: WindowSpec,
  innerSchema: readonly SqlColumnSchema[],
): SqlColumnType {
  if (window.name === "BOOL_AND" || window.name === "BOOL_OR") return "boolean";
  const carries =
    window.name === "MIN" ||
    window.name === "MAX" ||
    window.name === "LAG" ||
    window.name === "LEAD" ||
    window.name === "FIRST_VALUE" ||
    window.name === "LAST_VALUE" ||
    window.name === "NTH_VALUE";
  if (carries && window.argumentAlias !== undefined) {
    return innerSchema.find(({ name }) => name === window.argumentAlias)?.type ?? "number";
  }
  if (
    (window.name === "SUM" || window.name === "AVG") &&
    window.argumentAlias !== undefined &&
    innerSchema.find(({ name }) => name === window.argumentAlias)?.sqlDomain?.kind === "numeric"
  ) {
    return "string";
  }
  return "number";
}

/** Logical domain carried or produced by a window result, when its physical type is not enough. */
export function windowOutputDomain(
  window: WindowSpec,
  innerSchema: readonly SqlColumnSchema[],
): SqlDomain | undefined {
  if (window.argumentAlias === undefined) return undefined;
  const domain = innerSchema.find(({ name }) => name === window.argumentAlias)?.sqlDomain;
  if (domain === undefined) return undefined;
  if (
    window.name === "MIN" ||
    window.name === "MAX" ||
    window.name === "LAG" ||
    window.name === "LEAD" ||
    window.name === "FIRST_VALUE" ||
    window.name === "LAST_VALUE" ||
    window.name === "NTH_VALUE" ||
    ((window.name === "SUM" || window.name === "AVG") && domain.kind === "numeric")
  ) {
    return domain;
  }
  return undefined;
}

const MAX_RECURSIVE_ITERATIONS = 10_000;
const MAX_RECURSIVE_ROWS = 1_000_000;

type RowContext = Record<string, DatabaseRow | undefined>;

interface Token {
  kind: "identifier" | "number" | "string" | "operator" | "punctuation" | "parameter" | "eof";
  /** For parameter tokens: the 1-based number of `$n`, or "" for positional `?`. */
  text: string;
  /** A number's original spelling, when different from its normalized text. */
  numericSource?: string;
  /** A `"double-quoted"` identifier: never a keyword, its text taken exactly as written. */
  quoted?: boolean;
  /** A `U&'…'` string (next/ only) whose `text` is its body, escapes not yet decoded. */
  unicode?: boolean;
  /**
   * Half-open character span in the tokenized text. String tokens span their quotes even though
   * `text` holds the unescaped value, so a squiggle covers what the author actually typed.
   */
  start: number;
  end: number;
}

const nonTextModifierKeyword =
  /^(?:default|null|true|false|current_(?:date|time|timestamp|user|role|catalog|schema)|localtime|localtimestamp|session_user|system_user|user)$/i;
// PostgreSQL reserved words that cannot start a scalar expression as a bare identifier.
const reservedModifierWord = new Set(
  (
    "ALL ANALYSE ANALYZE AND ANY AS ASC ASYMMETRIC BOTH CHECK COLLATE COLUMN CONSTRAINT CREATE " +
    "DEFERRABLE DESC DISTINCT DO ELSE END EXCEPT FETCH FOR FOREIGN FROM GRANT GROUP HAVING IN " +
    "INITIALLY INTERSECT INTO LATERAL LEADING LIMIT OFFSET ON ONLY OR ORDER PLACING PRIMARY " +
    "REFERENCES RETURNING SELECT SOME SYMMETRIC TABLE THEN TO TRAILING UNION USING " +
    "VARIADIC WHEN WHERE WINDOW WITH"
  ).split(" "),
);
// These PostgreSQL type/function-name keywords require a call or typed string in this position.
const modifierTypeOrFunction = new Set(
  (
    "AUTHORIZATION BINARY COLLATION CONCURRENTLY CROSS FREEZE FULL ILIKE INNER IS ISNULL JOIN " +
    "LEFT LIKE NATURAL NOTNULL OUTER OVERLAPS RIGHT SIMILAR TABLESAMPLE VERBOSE"
  ).split(" "),
);

/** PostgreSQL accepts a simple constant or identifier, optionally parenthesized, as a modifier. */
function numericModifierText(tokens: readonly Token[], start: number, end: number): string | null {
  let negative = false;
  let signed = false;
  while (start < end - 1) {
    const first = tokens[start];
    if (first?.kind === "punctuation" && first.text === "(" && tokens[end - 1]?.text === ")") {
      start++;
      end--;
    } else if (first?.kind === "operator" && first.text === "-") {
      negative = !negative;
      signed = true;
      start++;
    } else return null;
  }
  const token = tokens[start];
  if (token === undefined || end !== start + 1) return null;
  if (token.kind === "number") return (negative ? "-" : "") + (token.numericSource ?? token.text);
  if (signed) return null;
  if (token.kind === "string" || (token.kind === "identifier" && token.quoted === true))
    return token.text;
  if (token.kind === "identifier" && !nonTextModifierKeyword.test(token.text))
    return token.text.toLowerCase();
  return null;
}

/**
 * The 0.x one-row source behind a FROM-less SELECT (`mint("dual")` under 0.x). Its hidden column
 * keeps the row alive through columnar conversion. It is a legal quoted identifier, so only the
 * 0.x engine, which tells the source by it, uses it; next/ marks the source `noFrom`.
 */
export { DUAL_TABLE } from "../plan/model.js";

/**
 * The one-row source of a block with no FROM. Under next/ it is marked `noFrom`, so nothing that
 * walks a parse mistakes a real relation named like it for it (#69 r19 review P2-2).
 */
function noFromSource(): TableSource {
  const name = mint("dual");
  return recordDeclaredTypes
    ? { table: name, alias: name, noFrom: true }
    : { table: name, alias: name };
}

/**
 * Whether `source` is the one-row source of a block with no FROM. next/ tells it by its marker, so
 * a real relation named like it is a relation; the 0.x engine keeps telling it by name.
 */
export function isNoFromSource(source: TableSource): boolean {
  return recordDeclaredTypes ? source.noFrom === true : source.table === DUAL_TABLE;
}

/** `SELECT * FROM source`. */
function wholeSourceBlock(source: TableSource): CompiledQuery {
  return {
    sql: "(cte)",
    base: source,
    joins: [],
    select: [{ expression: { kind: "wildcard" }, alias: "*" }],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
}

/** The dual source's single row, shared by every resolution path. */
export function dualTableRows(): DatabaseRow[] {
  return [{ [DUAL_TABLE]: 1 }];
}

const createTableTypeNames: ReadonlyMap<string, SqlColumnType> = new Map([
  ["BOOLEAN", "boolean"],
  ["BOOL", "boolean"],
  ["INTEGER", "number"],
  ["INT", "number"],
  ["INT4", "number"],
  ["BIGINT", "number"],
  ["INT8", "number"],
  ["SMALLINT", "number"],
  ["INT2", "number"],
  ["REAL", "number"],
  ["FLOAT4", "number"],
  ["FLOAT", "number"],
  ["FLOAT8", "number"],
  ["TEXT", "string"],
  ["VARCHAR", "string"],
  ["CHAR", "string"],
  ["CHARACTER", "string"],
  ["STRING", "string"],
  ["TIMESTAMP", "datetime"],
  ["TIMESTAMPTZ", "datetime"],
  ["DATETIME", "datetime"],
]);

// Numeric type words by PostgreSQL's canonical name, recorded with text widths for
// lowering only. `FLOAT(p ≤ 24)` is real.
const declaredNumericNames = new Map<string, DeclaredNumericTypeName>(
  (
    [
      ["smallint", "SMALLINT INT2 SMALLSERIAL"],
      ["integer", "INTEGER INT INT4 SERIAL"],
      ["bigint", "BIGINT INT8 BIGSERIAL"],
      ["real", "REAL FLOAT4"],
      ["double precision", "DOUBLE FLOAT8 FLOAT"],
    ] as const
  ).flatMap(([name, words]) => words.split(" ").map((word) => [word, name] as const)),
);
let recordDeclaredTypes = false;

/**
 * Runs `compile` with `declaredTypeName` / `declaredLength` on numeric and character column
 * definitions and CAST targets, and with PostgreSQL's end of a `--` comment: a line
 * feed or a carriage return (`tokenize`).
 * For lowering only: outside it, compiled plans are exactly as before.
 */
export function compileWithDeclaredTypes<T>(compile: () => T): T {
  const outer = recordDeclaredTypes;
  recordDeclaredTypes = true;
  setNativeNames(true);
  try {
    return compile();
  } finally {
    recordDeclaredTypes = outer;
    setNativeNames(outer);
  }
}

let volatileRelations: ReadonlySet<string> | undefined;

/**
 * Runs `compile` knowing the views whose queries call a volatile function: a CTE that reads one
 * is volatile too, and is computed once (plan/model.ts `SharedCte`).
 */
export function compileWithVolatileRelations<T>(names: ReadonlySet<string>, compile: () => T): T {
  const outer = volatileRelations;
  volatileRelations = names;
  try {
    return compile();
  } finally {
    volatileRelations = outer;
  }
}

/** Numbers the names of shared CTEs, for the life of the process. */
let sharedCtes = 0;

/** Whether any statement ever had a shared CTE; if not, no parsed statement holds one. */
export function sharedCtesParsed(): boolean {
  return sharedCtes > 0;
}

/** Creates a shared CTE programmatically (e.g. a materialized LATERAL prefix) and marks it active. */
export function registerSharedCte(label: string, body: CompiledQuery): SharedCte {
  return { name: mint("shared cte", ++sharedCtes, label), body };
}

/**
 * Whether the current compilation runs under `compileWithDeclaredTypes`. There the parser and
 * optimizer keep typed expressions instead of folding them with the current engine's number
 * semantics (lowering folds after overload resolution).
 */
export function declaredTypesActive(): boolean {
  return recordDeclaredTypes;
}

/** PostgreSQL's longest VARCHAR(n) and CHAR(n) (MaxAttrSize). */
const MAX_CHARACTER_LENGTH = 10_485_760;

function declaredType(
  word: string,
  width?: number,
  varying?: boolean,
): { declaredTypeName?: DeclaredNumericTypeName; declaredLength?: DeclaredTextLength } {
  if (!recordDeclaredTypes) return {};
  if (width !== undefined && width !== 6 && createTableTypeNames.get(word) === "datetime")
    throw new TypeError("TIMESTAMP precision other than 6 is not supported");
  // VARCHAR(n) and CHARACTER VARYING(n); CHAR and CHARACTER are CHAR(1) without a width.
  if (word === "VARCHAR" || (word === "CHARACTER" && varying === true))
    return width === undefined ? {} : { declaredLength: { length: width, fixed: false } };
  if (word === "CHAR" || word === "CHARACTER")
    return { declaredLength: { length: width ?? 1, fixed: true } };
  const name = declaredNumericNames.get(word);
  if (name === undefined) return {};
  return {
    declaredTypeName: word === "FLOAT" && width !== undefined && width <= 24 ? "real" : name,
  };
}

/** PostgreSQL's integer type names, including the internal spellings pg_dump emits. */
const integerTypeNames: ReadonlySet<string> = new Set([
  "INTEGER",
  "INT",
  "INT4",
  "BIGINT",
  "INT8",
  "SMALLINT",
  "INT2",
]);

const clauseKeywords = new Set([
  "WHERE",
  "FOR",
  "NATURAL",
  "USING",
  "OUTER",
  "WINDOW",
  "GROUP",
  "HAVING",
  "ORDER",
  "LIMIT",
  "OFFSET",
  "FETCH",
  "INTERSECT",
  "EXCEPT",
  "JOIN",
  "INNER",
  "LEFT",
  "RIGHT",
  "FULL",
  "CROSS",
  "UNION",
  "RETURNING",
]);
/**
 * Words that cannot be a column label written without AS (`SELECT amount total`): the clause
 * keywords above, PostgreSQL's reserved words, and the operator words the expression grammar
 * reads after an operand. A quoted identifier is never one of them.
 */
const bareLabelStopWords = new Set([
  ...clauseKeywords,
  "ALL",
  "AND",
  "ANY",
  "ARRAY",
  "AS",
  "ASC",
  "AT",
  "BETWEEN",
  "BOTH",
  "CASE",
  "CAST",
  "CHECK",
  "COLLATE",
  "COLUMN",
  "CONSTRAINT",
  "CREATE",
  "DEFAULT",
  "DESC",
  "DISTINCT",
  "DO",
  "ELSE",
  "END",
  "ESCAPE",
  "FALSE",
  "FILTER",
  "FOR",
  "FOREIGN",
  "FROM",
  "GRANT",
  "ILIKE",
  "IN",
  "INTO",
  "IS",
  "ISNULL",
  "LATERAL",
  "LEADING",
  "LIKE",
  "NOT",
  "NOTNULL",
  "NULL",
  "ON",
  "ONLY",
  "OR",
  "OVER",
  "OVERLAPS",
  "PLACING",
  "PRIMARY",
  "REFERENCES",
  "SELECT",
  "SIMILAR",
  "SOME",
  "TABLE",
  "THEN",
  "TO",
  "TRAILING",
  "TRUE",
  "UNIQUE",
  "USER",
  "VALUES",
  "WHEN",
  "WITH",
  "WITHIN",
  "WITHOUT",
]);
const aggregateNames = new Set<AggregateName>([
  "VAR_POP",
  "VAR_SAMP",
  "STDDEV_POP",
  "STDDEV_SAMP",
  "COUNT",
  "SUM",
  "AVG",
  "MIN",
  "MAX",
  "BOOL_AND",
  "BOOL_OR",
  "JSON_ARRAYAGG",
  "STRING_AGG",
  "PERCENTILE_CONT",
  "PERCENTILE_DISC",
  "MODE",
  "MINNOW_SINGLE_VALUE",
]);
/**
 * VARIANCE and STDDEV and their explicit forms, by name. Bare VARIANCE and STDDEV are the sample
 * forms, as in PostgreSQL. next/ lowers them as aggregates of their own; the 0.x executors have
 * no accumulator for them, so there the parser builds them from COUNT and SUM.
 */
const statisticalAggregates = new Map<string, AggregateName>([
  ["VAR_POP", "VAR_POP"],
  ["VAR_SAMP", "VAR_SAMP"],
  ["VARIANCE", "VAR_SAMP"],
  ["STDDEV_POP", "STDDEV_POP"],
  ["STDDEV_SAMP", "STDDEV_SAMP"],
  ["STDDEV", "STDDEV_SAMP"],
]);

/** Functions of any type that answer in it, or in JSON of it: PostgreSQL's `anyelement`. */
const polymorphicFunctions: ReadonlySet<string> = new Set([
  "FIRST_VALUE",
  "LAST_VALUE",
  "NTH_VALUE",
  "LAG",
  "LEAD",
  "ANY_VALUE",
  "MODE",
  "PERCENTILE_DISC",
  "JSON_AGG",
  "JSON_AGG_STRICT",
  "JSONB_AGG",
  "JSONB_AGG_STRICT",
]);

/**
 * Refuses a bare `'text'` or NULL as the one argument that gives `written` its type: PostgreSQL has
 * no type for it there. `'text'::text` has one.
 */
function requireTypedArgument(written: string, argument: Expression | undefined): void {
  if (
    !recordDeclaredTypes ||
    argument?.kind !== "literal" ||
    argument.internalSqlValue === true ||
    (argument.value !== null && typeof argument.value !== "string")
  )
    return;
  if (written === "ARRAY_AGG" || written === "SUM" || written === "AVG")
    throw new TypeError(`function ${written.toLowerCase()}(unknown) is not unique`);
  if (polymorphicFunctions.has(written))
    throw new TypeError("could not determine polymorphic type because input has type unknown");
}

interface CompileQueryOptions {
  /** Set false to skip deterministic plan rewrites, for example to snapshot the raw plan. */
  readonly optimize?: boolean;
}

/**
 * Trims the statement the parser sees while remembering how far that shifted every position, so
 * compile errors report offsets into the caller's own text rather than the trimmed copy.
 */
/** Single-statement rule for every route except CREATE TRIGGER bodies. */
function rejectSemicolons(tokens: Token[]): void {
  for (const token of tokens) {
    if (token.kind === "punctuation" && token.text === ";") {
      throw new SqlCompileError("Run one SELECT statement at a time", token.start, 1);
    }
  }
}

function normalizeSql(sql: string): { text: string; offset: number } {
  const text = sql.trim().replace(/;$/, "").trim();
  return { text: withoutEnd(text), offset: sql.length - sql.trimStart().length };
}

/**
 * `text` without a semicolon that only comments (or more semicolons) follow: as in PostgreSQL, it
 * ends the statement. The texts kept from a statement (a view's query) must not hold it. 0.x
 * refuses it as a second statement.
 */
function withoutEnd(text: string): string {
  // One in a constant or a comment looks the same here: the tokens decide.
  if (!recordDeclaredTypes || !/;\s*(?:;|--|\/\*)/.test(text)) return text;
  let tokens: Token[];
  try {
    tokens = tokenize(text);
  } catch {
    return text; // The caller reads it again, and reports the error at its place.
  }
  let end: number | undefined;
  for (let index = tokens.length - 2; index >= 0; index -= 1) {
    const token = tokens[index];
    if (token?.kind !== "punctuation" || token.text !== ";") break;
    end = token.start;
  }
  return end === undefined ? text : text.slice(0, end).trimEnd();
}

/**
 * `TABLE name` is the standard's spelling of `SELECT * FROM name`. The rewritten text is
 * longer than what was written, so `offset` carries the difference and an error located in the
 * rewritten text lands on the written statement.
 */
function normalizeQuerySql(sql: string): { text: string; offset: number } {
  const spelling = "SELECT * FROM ";
  const table = /^\s*TABLE\s+(?=[A-Za-z_"])/i.exec(sql);
  // The 1.0 parser reads the form wherever a query may stand (`#expandTable`).
  if (table === null || recordDeclaredTypes) return normalizeSql(sql);
  const { text } = normalizeSql(spelling + sql.slice(table[0].length));
  return { text, offset: table[0].length - spelling.length };
}

/**
 * Rethrows a compilation failure with a position. Errors that already carry one only shift into
 * the caller's coordinates; anything else takes the parser's current token as its anchor. Non-type
 * errors pass through untouched — they come from execution, not from reading the text.
 */
function throwLocated(error: unknown, offset: number, span: { start: number; end: number }): never {
  // A negative offset (the `TABLE name` rewrite lengthens the text) never lands before the start.
  if (error instanceof SqlCompileError) {
    if (offset === 0) throw error;
    const start = Math.max(error.offset + offset, 0);
    throw error instanceof SqlTypeModifierError
      ? new SqlTypeModifierError(error.message, start, error.length, error.sqlState)
      : new SqlCompileError(error.message, start, error.length);
  }
  if (error instanceof TypeError) {
    throw new SqlCompileError(
      error.message,
      Math.max(offset + span.start, 0),
      Math.max(span.end - span.start, 0),
    );
  }
  throw error;
}

/** One RETURNING item beyond a plain column: its statement text, output name, and the column it names when it is one. */
export interface ReturningItem {
  sql: string;
  alias: string;
  expression: Expression;
  /** The target column the item names, when it is a bare column reference. */
  column?: string;
}

interface JsonTableColumnSpec {
  readonly name: string;
  readonly type: SqlColumnType;
  readonly integer?: true;
  readonly sqlDomain?: SqlDomain;
  readonly declaredTypeName?: DeclaredNumericTypeName;
  readonly declaredLength?: DeclaredTextLength;
  readonly withoutTimeZone?: true;
  readonly path: string;
}

interface LegacyParseHooks {
  readonly evaluate: (expression: Expression) => unknown;
  readonly resolveStatementExpression: (expression: Expression) => Expression;
  readonly resolveStatementExactNumericConstants: (statement: CompiledStatement) => void;
  readonly annotatePlanTimestampText: (plan: CompiledQuery) => void;
  readonly annotatePlanIntegerDivision: (plan: CompiledQuery) => void;
  readonly resolvePlanExactNumericConstants: (plan: CompiledQuery) => void;
  readonly optimizePlan: (plan: CompiledQuery) => CompiledQuery;
  readonly parseJsonPath: (path: unknown, caller: string) => unknown;
  readonly exactNumericLiteral: (text: string) => string;
  readonly exactNumericAsNumber: (tagged: string) => number | undefined;
  readonly dateDomainValue: (text: string) => string | null;
  readonly timeDomainValue: (text: string) => string | null;
  readonly intervalDomainValue: (text: string) => string | null;
  readonly intervalLiteral: (text: string) => { months: number; milliseconds: number };
  readonly timestampLiteral: (text: string) => Date;
  readonly datetimeTypeKind: (expression: Expression) => DatetimeTypeKind | undefined;
  readonly seriesStepIsZero: (step: Expression) => boolean;
  readonly jsonTable: (
    document: Expression,
    rowPath: string,
    columns: readonly JsonTableColumnSpec[],
    nextDerivedSequence: () => number,
  ) => CompiledQuery;
}

function legacyParseHooks(): LegacyParseHooks {
  return {
    evaluate: (expression) => evaluate(expression, {}),
    resolveStatementExpression,
    resolveStatementExactNumericConstants,
    annotatePlanTimestampText,
    annotatePlanIntegerDivision,
    resolvePlanExactNumericConstants,
    optimizePlan,
    parseJsonPath,
    exactNumericLiteral,
    exactNumericAsNumber,
    dateDomainValue,
    timeDomainValue,
    intervalDomainValue,
    intervalLiteral,
    timestampLiteral,
    datetimeTypeKind,
    seriesStepIsZero,
    jsonTable: legacyJsonTableBlock,
  };
}

function legacyJsonTableBlock(
  document: Expression,
  rowPath: string,
  columns: readonly JsonTableColumnSpec[],
  nextDerivedSequence: () => number,
): CompiledQuery {
  const raw = externalSqlDomainValue(evaluate(document, {}));
  if (typeof raw !== "string") throw new TypeError("JSON_TABLE document must be JSON text");
  let parsed: unknown;
  try {
    parsed = parseJsonValue(raw);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw new TypeError("JSON_TABLE document is invalid JSON", { cause: error });
  }
  const members =
    rowPath === "$"
      ? [parsed]
      : rowPath === "$[*]" && Array.isArray(parsed)
        ? parsed
        : (() => {
            throw new TypeError("JSON_TABLE row path supports $ and $[*]");
          })();
  const blockFor = (member: unknown, empty = false): CompiledQuery => ({
    sql: "(json table row)",
    base: noFromSource(),
    joins: [],
    select: columns.map((column) => {
      const selected = jsonAtPath(boundedJsonText(member, false), column.path, "JSON_TABLE");
      const value =
        empty && recordDeclaredTypes
          ? null
          : empty
            ? column.sqlDomain?.kind === "numeric"
              ? jsonTableColumnValue(column, 0)
              : column.type === "number"
                ? 0
                : column.type === "boolean"
                  ? false
                  : column.type === "datetime"
                    ? new Date(0)
                    : ""
            : jsonTableColumnValue(column, selected.found ? selected.value : null);
      const literal: Expression = {
        kind: "literal",
        value,
        ...(column.sqlDomain === undefined
          ? {}
          : { internalSqlValue: true as const, sqlDomain: column.sqlDomain }),
      };
      if (!recordDeclaredTypes) return { expression: literal, alias: column.name };
      return { expression: wrapJsonTableDeclaredCast(literal, column), alias: column.name };
    }),
    predicates: empty
      ? [
          {
            left: { kind: "literal", value: false },
            operator: "IS TRUE",
            right: { kind: "literal", value: true },
          },
        ]
      : [],
    groupBy: [],
    having: [],
    orderBy: [],
  });
  return assembleJsonTableDerived(members, blockFor, nextDerivedSequence);
}

function wrapJsonTableDeclaredCast(
  literal: Expression,
  column: JsonTableColumnSpec,
  jsonTable = false,
): Expression {
  const domain = column.sqlDomain;
  const target: Expression = {
    kind: "literal",
    value:
      domain?.kind === "numeric"
        ? `numeric:${String(domain.precision ?? "")}:${String(domain.scale ?? "")}`
        : (domain?.kind ?? (column.integer === true ? "number-integer" : column.type)),
    ...(column.declaredTypeName === undefined ? {} : { declaredTypeName: column.declaredTypeName }),
    ...(column.declaredLength === undefined ? {} : { declaredLength: column.declaredLength }),
    ...(column.withoutTimeZone === true ? { timestamp: true as const } : {}),
    ...(jsonTable ? { jsonTable: true as const } : {}),
  };
  return { kind: "call", name: "CAST", arguments: [literal, target] };
}

function assembleJsonTableDerived(
  members: readonly unknown[],
  blockFor: (member: unknown, empty?: boolean) => CompiledQuery,
  nextDerivedSequence: () => number,
): CompiledQuery {
  const blocks =
    members.length === 0 ? [blockFor(null, true)] : members.map((member) => blockFor(member));
  const firstBlock = blocks[0];
  if (firstBlock === undefined) throw new TypeError("JSON_TABLE requires a row source");
  return blocks.length === 1
    ? firstBlock
    : ({
        sql: "(json table)",
        base: {
          table: mint("json table", nextDerivedSequence()),
          alias: "json_table",
          union: { blocks, ops: blocks.slice(1).map(() => "union all" as const) },
        },
        joins: [],
        select: [{ expression: { kind: "wildcard" as const }, alias: "*" }],
        predicates: [],
        groupBy: [],
        having: [],
        orderBy: [],
      } satisfies CompiledQuery);
}

const DOMAIN_TAG_PREFIX = "\u0000minnow-domain:";

function tagDomainLiteral(kind: string, payload: string): string {
  return `${DOMAIN_TAG_PREFIX}${kind}:${payload}`;
}

function nativeJsonTableDocumentText(expression: Expression): string {
  if (expression.kind === "literal" && typeof expression.value === "string") {
    const v = expression.value;
    if (v.startsWith(DOMAIN_TAG_PREFIX)) {
      const first = v.indexOf(":", DOMAIN_TAG_PREFIX.length);
      return first === -1 ? v : v.slice(first + 1);
    }
    return v;
  }
  if (
    expression.kind === "call" &&
    expression.name === "CAST" &&
    expression.arguments.length >= 2
  ) {
    const src = expression.arguments[0];
    if (src !== undefined) return nativeJsonTableDocumentText(src);
  }
  if (expression.kind === "binary" && expression.operator === "||") {
    return (
      nativeJsonTableDocumentText(expression.left) + nativeJsonTableDocumentText(expression.right)
    );
  }
  throw new TypeError("JSON_TABLE document must be JSON text");
}

/**
 * What a column path finds in a row's JSON, or undefined where it finds nothing or several values
 * (SQL/JSON's `NULL ON EMPTY` and `NULL ON ERROR`). Paths are lax, as PostgreSQL's are by default:
 * a member step looks into the elements of an array, and any other value is its own element 0.
 */
function nativeJsonTableAtPath(member: unknown, path: string): unknown {
  const text = path.trim();
  const unsupported = () => new TypeError(`JSON_TABLE path is not supported: ${text}`);
  if (/^(?:lax|strict)\s/iu.test(text)) throw unsupported();
  if (!text.startsWith("$")) throw new TypeError("JSON_TABLE paths start at $");
  let current: unknown[] = [member];
  const elements = (value: unknown): readonly unknown[] =>
    Array.isArray(value) ? (value as unknown[]) : [value];
  const named = (name: string): unknown[] =>
    current
      .flatMap(elements)
      .flatMap((value) =>
        value !== null &&
        typeof value === "object" &&
        !Array.isArray(value) &&
        !(value instanceof JsonNumber) &&
        Object.hasOwn(value, name)
          ? [(value as Record<string, unknown>)[name]]
          : [],
      );
  let cursor = 1;
  while (cursor < text.length) {
    if (text[cursor] === ".") {
      cursor += 1;
      const start = cursor;
      while (cursor < text.length && /[A-Za-z0-9_]/.test(text[cursor] ?? "")) cursor += 1;
      if (cursor === text.length && cursor === start)
        throw new TypeError("JSON_TABLE path expects a member name after .");
      if (cursor === start) throw unsupported();
      current = named(text.slice(start, cursor));
      continue;
    }
    if (text[cursor] === "[") {
      const close = text.indexOf("]", cursor);
      if (close === -1) throw new TypeError("JSON_TABLE path has an unclosed subscript");
      const inner = text.slice(cursor + 1, close).trim();
      cursor = close + 1;
      if (/^\d+$/.test(inner)) {
        const index = Number(inner);
        current = current.flatMap((value) => elements(value).slice(index, index + 1));
        continue;
      }
      const quoted = /^'(.*)'$/.exec(inner) ?? /^"(.*)"$/.exec(inner);
      if (quoted?.[1] !== undefined) {
        current = named(quoted[1]);
        continue;
      }
    }
    throw unsupported();
  }
  return current.length === 1 ? current[0] : undefined;
}

/**
 * The text a scalar JSON_TABLE column reads, as PostgreSQL's `JSON_VALUE` has it: a string's
 * characters, a number as JSONB writes it, `t` or `f`. JSON null, an object, and an array have none.
 */
function nativeJsonTableScalar(value: unknown): string | null {
  if (typeof value === "string") return value;
  if (typeof value === "boolean") return value ? "t" : "f";
  return value instanceof JsonNumber ? value.text : null;
}

/** One JSON_TABLE cell: `JSON_VALUE` for a scalar column, `JSON_QUERY` for a JSON or JSONB one. */
function nativeJsonTableCell(value: unknown, column: JsonTableColumnSpec): Expression {
  const kind = column.sqlDomain?.kind;
  const text =
    value === undefined
      ? null
      : kind === "json" || kind === "jsonb"
        ? boundedJsonText(value, false)
        : nativeJsonTableScalar(value);
  return wrapJsonTableDeclaredCast({ kind: "literal", value: text }, column, text !== null);
}

function nativeJsonTableBlock(
  document: Expression,
  rowPath: string,
  columns: readonly JsonTableColumnSpec[],
  nextDerivedSequence: () => number,
): CompiledQuery {
  const raw = nativeJsonTableDocumentText(document);
  // JSONB, which PostgreSQL reads the document as, cannot hold the character U+0000.
  if (/(?<!\\)(?:\\\\)*\\u0000/u.test(raw))
    throw new TypeError("unsupported Unicode escape sequence");
  let parsed: unknown;
  try {
    parsed = parseJsonValue(raw, true);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    throw new TypeError("invalid input syntax for type json", { cause: error });
  }
  const members =
    rowPath === "$"
      ? [parsed]
      : rowPath === "$[*]"
        ? Array.isArray(parsed)
          ? (parsed as unknown[])
          : [parsed]
        : (() => {
            throw new TypeError("JSON_TABLE row path supports only $ and $[*]");
          })();
  const blockFor = (member: unknown, empty = false): CompiledQuery => ({
    sql: "(json table row)",
    base: noFromSource(),
    joins: [],
    select: columns.map((column) => {
      const value = nativeJsonTableAtPath(member, column.path);
      return {
        expression: nativeJsonTableCell(empty ? undefined : value, column),
        alias: column.name,
      };
    }),
    predicates: empty
      ? [
          {
            left: { kind: "literal", value: false },
            operator: "IS TRUE",
            right: { kind: "literal", value: true },
          },
        ]
      : [],
    groupBy: [],
    having: [],
    orderBy: [],
  });
  return assembleJsonTableDerived(members, blockFor, nextDerivedSequence);
}

const NATIVE_TIMESTAMP_TEXT =
  /^(\d{4,6})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?)?(?: ?([Zz]|[+-]\d{2}(?::?\d{2})?))?(?: ([Bb][Cc]))?$/;
const NATIVE_MAX_DATE_MS = 8.64e15;

function nativeTimestampLiteral(text: string): Date {
  const match = NATIVE_TIMESTAMP_TEXT.exec(text.trim());
  if (match === null) throw new TypeError(`Invalid TIMESTAMP literal: ${text}`);
  const [
    ,
    yearText = "",
    monthText = "",
    dayText = "",
    hour = "0",
    minute = "0",
    second = "0",
    fraction = "",
    zone = "Z",
    era,
  ] = match;
  const bc = era !== undefined;
  const written = Number(yearText);
  const year = bc ? 1 - written : written;
  const month = Number(monthText);
  const day = Number(dayText);
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const monthDays = [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month - 1] ?? 0;
  if (written < 1 || day < 1 || day > monthDays) throw new TypeError(`Invalid TIMESTAMP: ${text}`);
  const offset = /^[Zz]$/.test(zone) ? "" : zone.replace(":", "");
  const offsetHours = offset === "" ? 0 : Number(offset.slice(1, 3));
  const offsetMinutes = offset === "" ? 0 : Number(offset.slice(3, 5) || "0");
  if (
    Number(hour) > 23 ||
    Number(minute) > 59 ||
    Number(second) >= 60 ||
    offsetHours > 15 ||
    offsetMinutes > 59
  ) {
    throw new TypeError(`Invalid TIMESTAMP fields: ${text}`);
  }
  const offsetMs = (offset.startsWith("-") ? -1 : 1) * (offsetHours * 60 + offsetMinutes) * 60_000;
  const ms =
    daysFromCivil(year, month - 1, day) * 86_400_000 +
    Number(hour) * 3_600_000 +
    Number(minute) * 60_000 +
    Number(second) * 1_000 +
    Number(fraction.padEnd(3, "0").slice(0, 3)) -
    offsetMs;
  if (!(Math.abs(ms) <= NATIVE_MAX_DATE_MS)) throw new TypeError(`Invalid TIMESTAMP: ${text}`);
  return new Date(ms);
}

export function compileQuery(sql: string, options: CompileQueryOptions = {}): CompiledQuery {
  return withLegacyAssemblyHooks(legacyAssemblyHooks(), () =>
    compileQueryInternal(sql, options, legacyParseHooks()),
  );
}

/**
 * Native 1.0 query parse entry: skips 0.x annotation/folding passes so 1.0 bundles tree-shake
 * the 0.x scalar runtime completely.
 */
export function compileNativeQuery(sql: string, options: CompileQueryOptions = {}): CompiledQuery {
  return withLegacyAssemblyHooks(undefined, () => compileQueryInternal(sql, options, undefined));
}

function compileQueryInternal(
  sql: string,
  options: CompileQueryOptions,
  legacy: LegacyParseHooks | undefined,
): CompiledQuery {
  validateSqlSource(sql);
  const { text, offset } = normalizeQuerySql(sql);
  if (text.length === 0) throw new SqlCompileError("Enter a SELECT query", offset, 0);
  let parser: Parser | undefined;
  let plan: CompiledQuery;
  let tokens: Token[];
  try {
    tokens = tokenize(text);
    rejectSemicolons(tokens);
    parser = new Parser(tokens, recordDeclaredTypes ? text : "", false, legacy);
    plan = parser.parse(text);
  } catch (error) {
    throwLocated(error, offset, parser?.span ?? { start: 0, end: text.length });
  }
  const catalogPlan = plan;
  let compiled: CompiledQuery;
  try {
    // A derived source's alias used as a value (`json_agg(agg)`) expands here, where its
    // columns are already known; a plain table's alias waits for the catalog. So do all of next/:
    // a column list may name only the first columns of a `SELECT *`.
    if (recordDeclaredTypes) rejectRepeatedColumnReferences(plan, () => undefined);
    else plan = expandRowReferences(plan, () => undefined);
    if (legacy !== undefined) {
      legacy.annotatePlanTimestampText(plan);
      legacy.annotatePlanIntegerDivision(plan);
      legacy.resolvePlanExactNumericConstants(plan);
    }
    // An alias can only hide one of a query around it.
    if (recordDeclaredTypes && parser.selectBlocks > 1) plan = separateAliases(plan);
    if (options.optimize === false && planHasPendingSelectShapes(plan)) {
      plan.preserveUnoptimizedShape = true;
    }
    compiled =
      options.optimize === false || planHasPendingSelectShapes(plan)
        ? plan
        : legacy !== undefined
          ? legacy.optimizePlan(plan)
          : optimizeNativePlan(plan);
  } catch (error) {
    // Compile-time rewrites (for example decorrelation) reject unsupported shapes; those
    // errors locate on the statement like any other compile failure.
    throwLocated(error, offset, { start: 0, end: text.length });
  }
  if (parser.parameterCount > 0) {
    compiled.parameterCount = parser.parameterCount;
    if (recordDeclaredTypes) {
      rememberNamedPlaceholders(compiled, namedPlaceholdersFromTokens(tokens));
    }
  }
  // The ORDER-BY-expression desugar wraps the parsed block in a projection, and execution paths
  // run that inner block on its own. The flags have to travel with it, or CURRENT_TIMESTAMP in a
  // WHERE clause would reach the executor unresolved whenever the query sorts by a hidden column.
  const flagged = [compiled, transparentProjectionSource(compiled)?.inner].filter(
    (block): block is CompiledQuery => block !== undefined,
  );
  for (const block of flagged) {
    if (parser.usesStatementDatetime) block.usesStatementDatetime = true;
    if (parser.usesSequenceCalls) block.usesSequenceCalls = true;
    if (parser.usesVolatileFunctions) block.usesVolatileFunctions = true;
    if (recordDeclaredTypes) copyCatalogDeclarations(catalogPlan, block);
    withRowLockCtes(block, parser.rowLockingCtes);
    withRowLock(block, parser.rowLocking);
  }
  return compiled;
}

/**
 * Reads a column DEFAULT into the catalog's own representation. Literal nodes stay structured;
 * every other variable-free SQL expression is preserved as authored for catalog introspection.
 */
function columnDefaultFor(
  expression: Expression,
  sql: string,
  exactNumeric: boolean,
): ColumnDefault {
  if (exactNumeric) {
    const literal =
      expression.kind === "binary" && isUnaryMinus(expression) ? expression.right : expression;
    if (literal.kind === "literal" && literal.exactText !== undefined)
      return { kind: "expression", sql };
  }
  // A negative number is a constant too: the parser reads `-36` as `-1 * 36`, and left as an
  // expression it would not fill the rows an ADD COLUMN finds, and could not be NOT NULL.
  if (
    expression.kind === "binary" &&
    expression.operator === "*" &&
    expression.left.kind === "literal" &&
    expression.left.value === -1 &&
    expression.right.kind === "literal" &&
    expression.right.internalSqlValue !== true &&
    typeof expression.right.value === "number"
  ) {
    const magnitude = expression.right.value;
    return { kind: "literal", value: magnitude === 0 ? 0 : -magnitude };
  }
  if (expression.kind === "literal") {
    const value = expression.value;
    if (typeof value === "boolean" || typeof value === "number" || typeof value === "string") {
      return { kind: "literal", value };
    }
    if (value instanceof Date) {
      if (recordDeclaredTypes) return { kind: "expression", sql };
      return { kind: "literal", value: copyDate(value) };
    }
  }
  return { kind: "expression", sql };
}

/**
 * One WHEN clause of a MERGE (F312). Branches are tried in order for each source row, and the
 * first whose match state and optional condition hold decides what happens to that row.
 */
type MergeBranch =
  | {
      when: "matched";
      condition?: Expression;
      action:
        | { kind: "update"; assignments: Array<{ column: string; expression: Expression }> }
        | { kind: "delete" };
    }
  | {
      when: "not-matched";
      condition?: Expression;
      action: { kind: "insert"; columns: string[]; values: Expression[] };
    };

/**
 * One FOREIGN KEY as written (E141-04). The parent column is optional in the text and defaults
 * to the parent's unique key, which is the only column this engine can reference.
 */
export interface ForeignKeyDefinition {
  name: string;
  column: string;
  columns?: string[];
  parentTable: string;
  parentColumn?: string;
  parentColumns?: string[];
  onDelete: "restrict" | "cascade" | "set null";
  /** False keeps the relationship without requiring the parent row: `NOT ENFORCED`. */
  enforced?: boolean;
}

export interface UniqueConstraintDefinition {
  name: string;
  columns: string[];
}

/** An INSERT value: a constant, SQL DEFAULT, or an unbound placeholder. */
interface DefaultInsertValue {
  readonly default: true;
}
interface DeferredInsertExpression {
  readonly expression: Expression;
}
export type InsertValue =
  QueryValue | DefaultInsertValue | DeferredInsertExpression | { parameter: number };

export function isDefaultInsertValue(value: InsertValue): value is DefaultInsertValue {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date) && "default" in value
  );
}

export function isDeferredInsertExpression(value: InsertValue): value is DeferredInsertExpression {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date) && "expression" in value
  );
}

/** The FROM / USING sources of an UPDATE or DELETE, joined to the target as a cross product. */
export interface MutationSources {
  base: TableSource;
  joins: JoinPlan[];
  /** ON conditions of parenthesized join groups, which filter the product like WHERE. */
  predicates: Predicate[];
}

export type CompiledStatement =
  | { kind: "select"; sql: string; parameterCount?: number }
  | {
      kind: "insert";
      table: string;
      /** `INSERT INTO t AS a`: the name ON CONFLICT and RETURNING may qualify the target by. */
      alias?: string;
      columns: string[];
      rows: InsertValue[][];
      /** PostgreSQL's one-row `DEFAULT VALUES` form; execution expands it to omitted columns. */
      defaultValues?: true;
      /** INSERT ... SELECT source; `rows` is then empty and fills at execution. */
      query?: CompiledQuery;
      /**
       * ON CONFLICT (column) DO NOTHING skips rows whose key exists. DO UPDATE SET with every
       * inserted column drawn from EXCLUDED is "replace" (whole-row upsert); a subset is
       * "update", which merges only the listed columns into existing rows.
       */
      onConflict?: {
        column: string;
        /** The full PostgreSQL conflict target; `column` remains the scalar fast-path name. */
        columns?: string[];
        /**
         * `ON CONFLICT DO NOTHING` with no target: the statement names no columns, and the
         * table's unique key is resolved at execution, where the catalog is known.
         */
        anyTarget?: true;
        action: "nothing" | "replace" | "update";
        /** Expressions evaluated against the stored target row and the proposed EXCLUDED row. */
        assignments?: Array<{ column: string; expression: Expression }>;
        /** PostgreSQL's post-conflict filter: false or unknown leaves the stored row untouched. */
        where?: Expression;
      };
      returning?: string[] | "*";
      /** RETURNING items that are not plain columns, evaluated over the affected rows. */
      returningItems?: ReturningItem[];
      parameterCount?: number;
    }
  | {
      kind: "update";
      table: string;
      /** `UPDATE t AS u`: the name the assignments, predicates, and RETURNING may qualify by. */
      alias?: string;
      assignments: Array<{ column: string; expression: Expression }>;
      predicates: Array<{ left: Expression; operator: PredicateOperator; right: Expression }>;
      /**
       * `UPDATE t SET … FROM sources WHERE …`: the extra sources the assignments and predicates
       * may read, joined to the target as PostgreSQL joins them. A target row matched by several
       * source rows is updated once, from the first match.
       */
      from?: MutationSources;
      returning?: string[] | "*";
      /** `RETURNING *`, which is the columns of `from` too; `target.*` is not. */
      returningSources?: true;
      /** RETURNING items that are not plain columns, evaluated over the affected rows. */
      returningItems?: ReturningItem[];
      parameterCount?: number;
    }
  | {
      kind: "delete";
      table: string;
      alias?: string;
      predicates: Array<{ left: Expression; operator: PredicateOperator; right: Expression }>;
      /** `DELETE FROM t USING sources WHERE …`: the extra sources the predicates may read. */
      from?: MutationSources;
      /** TRUNCATE, marked only under `compileWithDeclaredTypes` (it is a DELETE elsewhere). */
      truncate?: true;
      /** TRUNCATE … RESTART IDENTITY, marked only under `compileWithDeclaredTypes`. */
      restartIdentity?: true;
      returning?: string[] | "*";
      /** `RETURNING *`, which is the columns of `from` too; `target.*` is not. */
      returningSources?: true;
      /** RETURNING items that are not plain columns, evaluated over the affected rows. */
      returningItems?: ReturningItem[];
      parameterCount?: number;
    }
  | {
      kind: "create-table";
      table: string;
      columns: Array<{
        name: string;
        type: SqlColumnType;
        integer?: true;
        sqlDomain?: SqlDomain;
        /** A datetime declared TIMESTAMP (without time zone); absent for TIMESTAMPTZ. */
        withoutTimeZone?: true;
        /** Only under `compileWithDeclaredTypes`. */
        declaredTypeName?: DeclaredNumericTypeName;
        declaredLength?: DeclaredTextLength;
        nullable?: boolean;
        defaultValue?: ColumnDefault;
        generatedValue?: ColumnGenerated;
        enumValues?: readonly string[];
        backfill?: Exclude<QueryValue, null>;
      }>;
      checks?: Array<{ name: string; sql: string }>;
      foreignKeys?: ForeignKeyDefinition[];
      uniqueKey?: string;
      compositePrimaryKey?: string[];
      uniqueConstraints?: UniqueConstraintDefinition[];
      /** CREATE TABLE IF NOT EXISTS: an existing table of that name is left alone. */
      ifNotExists?: boolean;
      /** Schema-owned objects carry this bit atomically with creation. */
      managed?: boolean;
      parameterCount?: number;
    }
  | { kind: "create-enum"; name: string; values: string[]; parameterCount?: number }
  | { kind: "create-sequence"; name: string; parameterCount?: number }
  | {
      kind: "create-index";
      index: string;
      table: string;
      columns: Array<{ name: string; direction: "asc" | "desc" }>;
      unique?: true;
      ifNotExists?: boolean;
      parameterCount?: number;
    }
  | { kind: "drop-index"; index: string; ifExists?: boolean; parameterCount?: number }
  | {
      kind: "create-trigger";
      table: string;
      trigger: {
        name: string;
        event: "insert" | "update" | "delete";
        timing: "before" | "after";
        statements: Array<{
          /** Body INSERT with every NEW.col / OLD.col rewritten to a positional placeholder. */
          sql: string;
          bindings: Array<{ source: "new" | "old"; column: string }>;
        }>;
      };
      parameterCount?: number;
    }
  | { kind: "drop-trigger"; name: string; parameterCount?: number }
  | {
      kind: "create-table-as";
      table: string;
      query: CompiledQuery;
      ifNotExists?: boolean;
      parameterCount?: number;
    }
  | { kind: "drop-table"; table: string; ifExists?: boolean; parameterCount?: number }
  | {
      kind: "create-view";
      view: string;
      sql: string;
      orReplace?: boolean;
      /** Schema-owned objects carry this bit atomically with creation. */
      managed?: boolean;
      parameterCount?: number;
    }
  | { kind: "drop-view"; view: string; ifExists?: boolean; parameterCount?: number }
  /** A session setting, accepted and ignored: `SET name TO value`, `RESET name`. */
  | {
      kind: "set";
      action: "set" | "reset";
      name: string;
      parameterCount?: number;
      /** SET TRANSACTION's modes, in written order: they change the current transaction. */
      transactionModes?: TransactionMode[];
    }
  /** `SHOW name`: the engine's value for a PostgreSQL setting, as one row. */
  | { kind: "show"; name: string; parameterCount?: number }
  | {
      kind: "transaction";
      action: "begin" | "commit" | "rollback" | "savepoint" | "rollback-to" | "release";
      name?: string;
      parameterCount?: number;
      /** BEGIN / START TRANSACTION's modes, in written order (absent when none). */
      modes?: TransactionMode[];
    }
  | {
      kind: "merge";
      /** The target table, and the correlation name its columns are read under. */
      table: string;
      alias: string;
      /**
       * The source: a table or view by name, or a parenthesized query kept as its own text —
       * the statement re-reads it through the ordinary query pipeline, so a source query sees
       * views, CTEs, and joins exactly as it would on its own. `columnAliases` renames its
       * columns, as in `USING (VALUES (1, 2)) AS s(a, b)`.
       */
      source: { alias: string; table?: string; sql?: string; columnAliases?: string[] };
      /**
       * The match condition. The engine requires it to equate the target's unique key with a
       * source expression, which is also what makes each source row match at most one target
       * row — the standard's cardinality violation cannot arise.
       */
      on: Expression;
      branches: MergeBranch[];
      parameterCount?: number;
    }
  | {
      kind: "add-column";
      table: string;
      column: {
        name: string;
        type: SqlColumnType;
        integer?: true;
        sqlDomain?: SqlDomain;
        /** A datetime declared TIMESTAMP (without time zone); absent for TIMESTAMPTZ. */
        withoutTimeZone?: true;
        /** Only under `compileWithDeclaredTypes`. */
        declaredTypeName?: DeclaredNumericTypeName;
        declaredLength?: DeclaredTextLength;
        nullable?: boolean;
        defaultValue?: ColumnDefault;
        generatedValue?: ColumnGenerated;
        enumValues?: readonly string[];
        backfill?: Exclude<QueryValue, null>;
      };
      /** Schema migrations may add a proven non-null column by supplying a backfill. */
      allowNonNullableWithBackfill?: boolean;
      /** ADD COLUMN IF NOT EXISTS: an existing column of that name is left alone. */
      ifNotExists?: true;
      parameterCount?: number;
    }
  | {
      kind: "rename-column";
      table: string;
      from: string;
      to: string;
      parameterCount?: number;
    }
  | {
      kind: "drop-column";
      table: string;
      column: string;
      ifExists?: true;
      parameterCount?: number;
    };

/**
 * Parses CREATE TRIGGER name AFTER INSERT|UPDATE|DELETE ON table [FOR EACH ROW]
 * BEGIN insert; ... END. Body statements are INSERT ... VALUES with NEW.col / OLD.col
 * references; each reference rewrites to a positional placeholder recorded in order, so
 * firing is one bindStatementParameters call per affected row against machinery that
 * already exists. Bodies cannot carry their own parameters — placeholder order is the
 * binding order.
 */
/**
 * BEGIN / START TRANSACTION, COMMIT, and ROLLBACK (E151). The optional noise the standard and
 * the dialects allow around them — WORK, TRANSACTION, and the read-write access mode — parses
 * and carries no meaning here: this engine has one isolation level, snapshot, and no read-only
 * mode a transaction could relax into.
 */
/**
 * `SET [SESSION | LOCAL] name {TO | =} value`, `SET TIME ZONE zone`, `SET TRANSACTION …`, and
 * `RESET name | ALL`: PostgreSQL's session settings. An embedded single-session engine has no
 * search path, timeouts, encodings, or isolation levels to configure, so these are accepted and
 * ignored — migration tools and drivers issue them on every connection. The one setting with a
 * meaning here is the time zone: every datetime is an instant in UTC, so only UTC (or the
 * default) is accepted, and another zone is refused rather than silently ignored.
 */
function parseSettingStatement(keyword: string, tokens: Token[]): CompiledStatement {
  const words = tokens.filter((token) => token.kind !== "eof");
  const upperAt = (at: number): string | undefined => {
    const word = words[at];
    return word?.kind === "identifier" && word.quoted !== true
      ? word.text.toUpperCase()
      : undefined;
  };
  if (keyword === "RESET") {
    const name = words[1];
    if (name === undefined || (name.kind !== "identifier" && name.kind !== "string")) {
      throw new TypeError("RESET takes a setting name or ALL");
    }
    return { kind: "set", action: "reset", name: name.text };
  }
  let index = 1;
  if (upperAt(index) === "SESSION" || upperAt(index) === "LOCAL") index += 1;
  if (upperAt(index) === "TIME" && upperAt(index + 1) === "ZONE") {
    const zone = words[index + 2];
    const spelled = zone?.kind === "string" ? zone.text : zone?.text.toUpperCase();
    const utc =
      spelled === undefined ||
      spelled.toUpperCase() === "UTC" ||
      spelled.toUpperCase() === "DEFAULT" ||
      spelled.toUpperCase() === "LOCAL" ||
      spelled === "Etc/UTC" ||
      spelled === "GMT";
    if (!utc) {
      throw new TypeError(
        `SET TIME ZONE ${zone?.text ?? ""} is not supported: every datetime is an instant in UTC`,
      );
    }
    return { kind: "set", action: "set", name: "timezone" };
  }
  if (index === 2 && upperAt(1) === "SESSION" && upperAt(2) === "CHARACTERISTICS") {
    throw new TypeError(
      "SET SESSION CHARACTERISTICS AS TRANSACTION is not supported: set each transaction's mode with BEGIN or SET TRANSACTION",
    );
  }
  if (upperAt(index) === "TRANSACTION") {
    const transactionModes = parseTransactionModes(words, index + 1, "SET TRANSACTION");
    if (transactionModes.length === 0) {
      const last = words.at(-1);
      throw new SqlCompileError("syntax error at end of input", last?.end ?? 0, 0);
    }
    return { kind: "set", action: "set", name: "transaction", transactionModes };
  }
  if (upperAt(index) === "CONSTRAINTS") {
    return { kind: "set", action: "set", name: "constraints" };
  }
  const name = words[index];
  if (name?.kind !== "identifier") {
    throw new TypeError(`Expected a setting name, found ${name?.text ?? "end of input"}`);
  }
  let cursor = index + 1;
  while (words[cursor]?.text === ".") cursor += 2;
  const settingName = words
    .slice(index, cursor)
    .map((token) => token.text)
    .join("");
  const separator = words[cursor];
  if (
    separator === undefined ||
    (separator.text.toUpperCase() !== "TO" && separator.text !== "=")
  ) {
    throw new TypeError(`SET ${settingName} takes TO or = and a value`);
  }
  if (words[cursor + 1] === undefined) throw new TypeError(`SET ${settingName} needs a value`);
  if (settingName.toLowerCase() === "timezone" || settingName.toLowerCase() === "time_zone") {
    const zone = words[cursor + 1];
    const spelled = zone?.kind === "string" ? zone.text : (zone?.text ?? "");
    if (!["utc", "default", "local", "etc/utc", "gmt"].includes(spelled.toLowerCase())) {
      throw new TypeError(
        `SET ${settingName} = ${zone?.text ?? ""} is not supported: every datetime is an instant in UTC`,
      );
    }
  }
  return { kind: "set", action: "set", name: settingName };
}

/**
 * `TRUNCATE [TABLE] name [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT]` removes
 * every row of one table, which is exactly an unfiltered DELETE here: there is no per-row
 * cost to skip and no sequence state to reset differently. Several tables in one statement and
 * CASCADE onto dependents are not supported; issue one TRUNCATE per table.
 */
function parseTruncateStatement(tokens: Token[]): CompiledStatement {
  const words = tokens.filter((token) => token.kind !== "eof");
  let index = 1;
  const upperAt = (at: number): string | undefined => {
    const word = words[at];
    return word?.kind === "identifier" && word.quoted !== true
      ? word.text.toUpperCase()
      : undefined;
  };
  if (upperAt(index) === "TABLE") index += 1;
  if (upperAt(index) === "ONLY") index += 1;
  const table = words[index];
  if (table?.kind !== "identifier") {
    throw new TypeError(`Expected table name, found ${table?.text ?? "end of input"}`);
  }
  index += 1;
  if (words[index]?.text === ",") throw new TypeError("TRUNCATE takes one table at a time");
  let restartIdentity = false;
  if (upperAt(index) === "RESTART" || upperAt(index) === "CONTINUE") {
    if (upperAt(index + 1) !== "IDENTITY") {
      throw new TypeError(`Expected IDENTITY, found ${words[index + 1]?.text ?? "end of input"}`);
    }
    restartIdentity = upperAt(index) === "RESTART";
    index += 2;
  }
  if (upperAt(index) === "CASCADE") {
    throw new TypeError("TRUNCATE CASCADE is not supported; truncate dependents explicitly");
  }
  if (upperAt(index) === "RESTRICT") index += 1;
  if (index !== words.length) {
    throw new TypeError(`Unexpected input after TRUNCATE: ${words[index]?.text ?? ""}`);
  }
  return recordDeclaredTypes
    ? {
        kind: "delete",
        table: table.quoted === true ? table.text : table.text.toLowerCase(),
        predicates: [],
        truncate: true,
        ...(restartIdentity ? { restartIdentity: true as const } : {}),
      }
    : { kind: "delete", table: table.text, predicates: [] };
}

function parseTransactionStatement(keyword: string, tokens: Token[]): CompiledStatement {
  const identifierAt = (index: number): string => {
    const token = tokens[index];
    if (token?.kind !== "identifier") {
      throw new TypeError(`Expected savepoint name, found ${token?.text ?? "end of input"}`);
    }
    return recordDeclaredTypes && token.quoted !== true ? token.text.toLowerCase() : token.text;
  };
  if (keyword === "SAVEPOINT") {
    const name = identifierAt(1);
    if (tokens[2]?.kind !== "eof") throw new TypeError("Unexpected input after SAVEPOINT name");
    return { kind: "transaction", action: "savepoint", name };
  }
  if (keyword === "RELEASE") {
    const hasNoise =
      tokens[1]?.kind === "identifier" && tokens[1].text.toUpperCase() === "SAVEPOINT";
    const name = identifierAt(hasNoise ? 2 : 1);
    if (tokens[hasNoise ? 3 : 2]?.kind !== "eof") {
      throw new TypeError("Unexpected input after RELEASE name");
    }
    return { kind: "transaction", action: "release", name };
  }
  if (
    keyword === "ROLLBACK" &&
    tokens[1]?.kind === "identifier" &&
    tokens[1].text.toUpperCase() === "TO"
  ) {
    const hasNoise =
      tokens[2]?.kind === "identifier" && tokens[2].text.toUpperCase() === "SAVEPOINT";
    const name = identifierAt(hasNoise ? 3 : 2);
    if (tokens[hasNoise ? 4 : 3]?.kind !== "eof") {
      throw new TypeError("Unexpected input after ROLLBACK TO name");
    }
    return { kind: "transaction", action: "rollback-to", name };
  }
  // BEGIN [WORK | TRANSACTION] [mode [[,] mode] …], START TRANSACTION [modes],
  // COMMIT | END | ROLLBACK | ABORT [WORK | TRANSACTION] (PostgreSQL's grammar).
  const upper = (index: number): string | undefined => {
    const token = tokens[index];
    return token?.kind === "identifier" && token.quoted !== true
      ? token.text.toUpperCase()
      : undefined;
  };
  let index = 1;
  if (keyword === "START") {
    if (upper(index) !== "TRANSACTION") throw new TypeError("Expected START TRANSACTION");
    index += 1;
  } else if (upper(index) === "WORK" || upper(index) === "TRANSACTION") index += 1;
  const begins = keyword === "START" || keyword === "BEGIN";
  const action = begins
    ? "begin"
    : keyword === "END"
      ? "commit"
      : keyword === "ABORT"
        ? "rollback"
        : (keyword.toLowerCase() as "commit" | "rollback");
  if (!begins) {
    const extra = tokens[index];
    if (extra !== undefined && extra.kind !== "eof")
      throw new TypeError(`${keyword} takes no ${extra.text}: this engine has one isolation level`);
    return { kind: "transaction", action };
  }
  const modes = parseTransactionModes(tokens, index, "BEGIN");
  return { kind: "transaction", action, ...(modes.length === 0 ? {} : { modes }) };
}

/**
 * One transaction mode as written (PostgreSQL's `transaction_mode`), in order, including
 * duplicates. Validate each item in order before using the last value of each kind.
 */
export type TransactionMode =
  | { readonly kind: "access"; readonly readOnly: boolean }
  | {
      readonly kind: "isolation";
      readonly level: "read uncommitted" | "read committed" | "repeatable read";
    }
  | { readonly kind: "deferrable"; readonly deferrable: boolean };

/**
 * `mode [[,] mode] …` from `tokens[start]` to the end. Every transaction reads one snapshot and
 * commits atomically, which satisfies READ UNCOMMITTED, READ COMMITTED and REPEATABLE READ;
 * SERIALIZABLE promises more than that and is refused.
 */
function parseTransactionModes(
  tokens: readonly Token[],
  start: number,
  statement: string,
): TransactionMode[] {
  const upper = (index: number): string | undefined => {
    const token = tokens[index];
    return token?.kind === "identifier" && token.quoted !== true
      ? token.text.toUpperCase()
      : undefined;
  };
  const syntax = (index: number): never => {
    const token = tokens[index];
    throw new SqlCompileError(
      `syntax error at or near "${token?.kind === "eof" || token === undefined ? "end of input" : token.text}"`,
      token?.start ?? 0,
      token === undefined || token.kind === "eof" ? 0 : token.end - token.start,
    );
  };
  const modes: TransactionMode[] = [];
  let index = start;
  const done = () => tokens[index] === undefined || tokens[index]?.kind === "eof";
  while (!done()) {
    if (modes.length > 0 && tokens[index]?.kind === "punctuation" && tokens[index]?.text === ",") {
      index += 1;
      if (done()) syntax(index);
    }
    const word = upper(index);
    if (word === "READ" && (upper(index + 1) === "ONLY" || upper(index + 1) === "WRITE")) {
      modes.push({ kind: "access", readOnly: upper(index + 1) === "ONLY" });
      index += 2;
    } else if (word === "DEFERRABLE") {
      modes.push({ kind: "deferrable", deferrable: true });
      index += 1;
    } else if (word === "NOT" && upper(index + 1) === "DEFERRABLE") {
      modes.push({ kind: "deferrable", deferrable: false });
      index += 2;
    } else if (word === "ISOLATION" && upper(index + 1) === "LEVEL") {
      const level = upper(index + 2);
      if (level === "SERIALIZABLE")
        throw new TypeError(
          `${statement} ISOLATION LEVEL SERIALIZABLE is not supported: the engine has one isolation level`,
        );
      if (level === "REPEATABLE" && upper(index + 3) === "READ") {
        modes.push({ kind: "isolation", level: "repeatable read" });
        index += 4;
      } else if (
        level === "READ" &&
        (upper(index + 3) === "COMMITTED" || upper(index + 3) === "UNCOMMITTED")
      ) {
        modes.push({
          kind: "isolation",
          level: upper(index + 3) === "COMMITTED" ? "read committed" : "read uncommitted",
        });
        index += 4;
      } else syntax(index + 2);
    } else syntax(index);
  }
  return modes;
}

/**
 * `UPDATE … SET column = DEFAULT`, as the parser leaves it: a reference no identifier can spell,
 * which execution replaces with the column's catalog default before anything evaluates it. A
 * path that missed the replacement fails on an unknown column rather than writing a value.
 */
export { UPDATE_DEFAULT_MARKER } from "./minted-names.js";
import { UPDATE_DEFAULT_MARKER } from "./minted-names.js";

/** Whether an UPDATE assignment is SQL `DEFAULT` rather than an expression. */
export function isUpdateDefaultAssignment(expression: Expression): boolean {
  return expression.kind === "column" && expression.reference === UPDATE_DEFAULT_MARKER;
}

/**
 * Compiles a stored catalog default — already validated by `validateDefaultExpression` when it
 * was declared — into the expression an UPDATE's `SET column = DEFAULT` assigns.
 */
export function compileDefaultExpression(sql: string): Expression {
  const parser = new Parser(tokenize(sql), sql, false, legacyParseHooks());
  return resolveExactNumericConstants(annotateTimestampText(parser.parseExpression()));
}

/** Native 1.0 default-expression parse entry (no 0.x constant folding or timestamp annotation). */
export function compileNativeDefaultExpression(sql: string): Expression {
  const parser = new Parser(tokenize(sql), sql);
  return parser.parseExpression();
}

/**
 * Compiles one CHECK constraint's stored text into the expression the writer evaluates per row.
 * Kept beside the parser because the same restrictions apply wherever a constraint is read: a
 * row condition over this table's columns, with no aggregate, window, subquery, or parameter.
 */
export function compileCheckExpression(sql: string, name: string): Expression {
  return compileCheckExpressionInternal(sql, name, legacyParseHooks());
}

/** Native 1.0 CHECK-constraint parse entry (no 0.x constant folding or timestamp annotation). */
export function compileNativeCheckExpression(sql: string, name: string): Expression {
  return compileCheckExpressionInternal(sql, name, undefined);
}

function compileCheckExpressionInternal(
  sql: string,
  name: string,
  legacy: LegacyParseHooks | undefined,
): Expression {
  const parser = new Parser(tokenize(sql), sql, false, legacy);
  const expression = parser.parseExpression();
  if (hasAggregate(expression) || containsWindow(expression) || containsParameter(expression)) {
    throw new TypeError(`CHECK ${name} takes a row condition over this table's own columns`);
  }
  return legacy !== undefined ? legacy.resolveStatementExpression(expression) : expression;
}

interface DefaultExpressionTarget {
  readonly name: string;
  readonly type: SqlColumnType;
  readonly sqlDomain?: SqlDomain;
}

/**
 * Parses and type-checks one catalog default. PostgreSQL defaults are variable-free scalar
 * expressions: functions and operators are allowed, while row references, parameters,
 * aggregates, windows, and subqueries are not.
 */
export function validateDefaultExpression(sql: string, target: DefaultExpressionTarget): void {
  const parser = new Parser(tokenize(sql), sql, false, legacyParseHooks());
  const expression = parser.parseExpression();
  const hasSubquery = (value: Expression): boolean =>
    value.kind === "subquery" ||
    value.kind === "exists" ||
    childExpressions(value).some(hasSubquery);
  if (
    expressionColumns(expression).length > 0 ||
    containsParameter(expression) ||
    hasAggregate(expression) ||
    containsWindow(expression) ||
    hasSubquery(expression)
  ) {
    throw new TypeError(`DEFAULT ${target.name} takes a variable-free scalar SQL expression`);
  }
  const plan: CompiledQuery = {
    sql: `(default ${target.name})`,
    base: noFromSource(),
    joins: [],
    select: [{ expression, alias: "value" }],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
  let inferred: SqlColumnType | undefined;
  try {
    inferred = inferBlockSchema(plan, new Map())[0]?.type;
  } catch (error) {
    if (!(error instanceof TypeError) || !error.message.startsWith("Cannot infer a column type")) {
      throw error;
    }
  }
  // A bare NULL is polymorphic in PostgreSQL; the destination column supplies its type.
  if (
    inferred !== undefined &&
    inferred !== target.type &&
    !(target.sqlDomain?.kind === "numeric" && inferred === "number")
  ) {
    throw new TypeError(
      `DEFAULT ${target.name} produces ${inferred}, but the column is ${target.type}`,
    );
  }
}

/**
 * CREATE [OR REPLACE] VIEW name AS <query>. The body is kept as the author's own text rather
 * than a re-rendered plan: the catalog stores what was written, and every read compiles it
 * through the same route any other statement takes.
 */
function parseCreateView(
  sql: string,
  tokens: Token[],
  orReplace: boolean,
  legacy: LegacyParseHooks | undefined,
): CompiledStatement {
  const cursor = orReplace ? 3 : 1;
  const keywordAt = (index: number, word: string): boolean => {
    const token = tokens[index];
    return (
      token?.kind === "identifier" && token.quoted !== true && token.text.toUpperCase() === word
    );
  };
  if (orReplace && !keywordAt(1, "OR")) throw new TypeError("Expected OR REPLACE");
  if (orReplace && !keywordAt(2, "REPLACE")) throw new TypeError("Expected OR REPLACE");
  const name = tokens[cursor + 1];
  if (name?.kind !== "identifier") throw new TypeError("Expected a view name");
  if (!keywordAt(cursor + 2, "AS")) {
    throw new TypeError("CREATE VIEW takes a name and AS <query>; column lists are not supported");
  }
  const body = tokens[cursor + 3];
  if (body === undefined || body.kind === "eof")
    throw new TypeError("CREATE VIEW requires a query");
  const view = recordDeclaredTypes && name.quoted !== true ? name.text.toLowerCase() : name.text;
  const text = sql.slice(body.start).trim();
  // Compiling now means a broken view fails where it is written, not on the first read.
  compileQueryInternal(text, {}, legacy);
  return { kind: "create-view", view, sql: text, ...(orReplace ? { orReplace: true } : {}) };
}

function parseCreateTrigger(
  text: string,
  tokens: Token[],
  legacy: LegacyParseHooks | undefined,
): CompiledStatement {
  let cursor = 2;
  const keywordAt = (index: number, keyword: string): boolean => {
    const token = tokens[index];
    return (
      token?.kind === "identifier" && token.quoted !== true && token.text.toUpperCase() === keyword
    );
  };
  const identifier = (what: string): string => {
    const token = tokens[cursor];
    if (token?.kind !== "identifier") throw new TypeError(`Expected ${what}`);
    cursor += 1;
    return recordDeclaredTypes && token.quoted !== true ? token.text.toLowerCase() : token.text;
  };
  const name = identifier("a trigger name");
  let timing: "before" | "after";
  if (keywordAt(cursor, "AFTER")) timing = "after";
  else if (keywordAt(cursor, "BEFORE")) timing = "before";
  else throw new TypeError("CREATE TRIGGER supports BEFORE and AFTER triggers");
  cursor += 1;
  const eventText = identifier("a trigger event").toUpperCase();
  if (eventText !== "INSERT" && eventText !== "UPDATE" && eventText !== "DELETE") {
    throw new TypeError("Trigger event must be INSERT, UPDATE, or DELETE");
  }
  const event = eventText.toLowerCase() as "insert" | "update" | "delete";
  if (!keywordAt(cursor, "ON")) throw new TypeError("Expected ON before the trigger table");
  cursor += 1;
  const table = identifier("the trigger table");
  if (keywordAt(cursor, "FOR")) {
    if (!keywordAt(cursor + 1, "EACH") || !keywordAt(cursor + 2, "ROW")) {
      throw new TypeError("Expected FOR EACH ROW");
    }
    cursor += 3;
  }
  if (!keywordAt(cursor, "BEGIN")) throw new TypeError("Trigger bodies use BEGIN ... END");
  cursor += 1;
  let endIndex = -1;
  for (let index = tokens.length - 1; index > cursor; index -= 1) {
    if (keywordAt(index, "END")) {
      endIndex = index;
      break;
    }
  }
  if (endIndex <= cursor) throw new TypeError("Trigger bodies use BEGIN ... END");
  const spans: Array<[number, number]> = [];
  let statementStart = cursor;
  for (let index = cursor; index < endIndex; index += 1) {
    const token = tokens[index];
    if (token?.kind === "punctuation" && token.text === ";") {
      if (index > statementStart) spans.push([statementStart, index]);
      statementStart = index + 1;
    }
  }
  if (endIndex > statementStart) spans.push([statementStart, endIndex]);
  if (spans.length === 0) throw new TypeError("A trigger body needs at least one statement");
  const statements = spans.map(([from, to]) => {
    const bindings: Array<{ source: "new" | "old"; column: string }> = [];
    const rewrites: Array<{ start: number; end: number }> = [];
    for (let index = from; index < to; index += 1) {
      const token = tokens[index];
      if (token?.kind === "parameter") {
        throw new TypeError("Trigger bodies cannot contain parameters");
      }
      if (
        (keywordAt(index, "NEW") || keywordAt(index, "OLD")) &&
        tokens[index + 1]?.kind === "punctuation" &&
        tokens[index + 1]?.text === "." &&
        tokens[index + 2]?.kind === "identifier" &&
        index + 2 < to
      ) {
        const source = (tokens[index] ?? { text: "" }).text.toLowerCase() as "new" | "old";
        bindings.push({ source, column: (tokens[index + 2] ?? { text: "" }).text });
        rewrites.push({
          start: tokens[index]?.start ?? 0,
          end: tokens[index + 2]?.end ?? 0,
        });
        index += 2;
      }
    }
    const sliceStart = tokens[from]?.start ?? 0;
    const sliceEnd = tokens[to - 1]?.end ?? sliceStart;
    let sql = text.slice(sliceStart, sliceEnd);
    for (let index = rewrites.length - 1; index >= 0; index -= 1) {
      const rewrite = rewrites[index];
      if (rewrite === undefined) continue;
      sql = `${sql.slice(0, rewrite.start - sliceStart)}?${sql.slice(rewrite.end - sliceStart)}`;
    }
    const compiled = compileStatementInternal(sql, legacy);
    if (compiled.kind !== "insert" && compiled.kind !== "update" && compiled.kind !== "delete") {
      throw new TypeError("Trigger bodies support INSERT, UPDATE, and DELETE statements");
    }
    if (compiled.kind === "insert" && compiled.query !== undefined) {
      throw new TypeError("Trigger body INSERTs use VALUES");
    }
    if (compiled.kind === "insert" && compiled.onConflict !== undefined) {
      throw new TypeError("Trigger body INSERTs cannot carry ON CONFLICT");
    }
    if (compiled.returning !== undefined) {
      throw new TypeError("Trigger bodies cannot carry RETURNING");
    }
    if ((compiled.parameterCount ?? 0) !== bindings.length) {
      throw new TypeError("Trigger body placeholders must all come from NEW/OLD references");
    }
    return { sql, bindings };
  });
  if (tokens[endIndex + 1]?.kind !== "eof") {
    throw new TypeError("Unexpected input after the trigger body END");
  }
  return { kind: "create-trigger", table, trigger: { name, event, timing, statements } };
}

/**
 * Routes one SQL statement: SELECT and WITH compile through the read-only query pipeline, while
 * INSERT ... VALUES, UPDATE ... SET, and DELETE FROM parse into mutation statements. Any other
 * leading keyword fails explicitly.
 */
export function compileStatement(sql: string): CompiledStatement {
  return withLegacyAssemblyHooks(legacyAssemblyHooks(), () =>
    compileStatementInternal(sql, legacyParseHooks()),
  );
}

/**
 * Native 1.0 statement parse entry: avoids 0.x runtime hooks so 1.0 bundles tree-shake the 0.x
 * scalar runtime completely.
 */
export function compileNativeStatement(sql: string): CompiledStatement {
  return withLegacyAssemblyHooks(undefined, () => compileStatementInternal(sql, undefined));
}

function compileStatementInternal(
  sql: string,
  legacy: LegacyParseHooks | undefined,
): CompiledStatement {
  validateSqlSource(sql);
  const { text, offset } = normalizeQuerySql(sql);
  if (text.length === 0) throw new SqlCompileError("Enter a SQL statement", offset, 0);
  let parser: Parser | undefined;
  try {
    const tokens = tokenize(text);
    const first = tokens[0];
    const keyword = first?.kind === "identifier" ? first.text.toUpperCase() : "";
    let second = tokens[1];
    const isTriggerDdl =
      (keyword === "CREATE" || keyword === "DROP") &&
      second?.kind === "identifier" &&
      second.text.toUpperCase() === "TRIGGER";
    if (recordDeclaredTypes && isTriggerDdl) {
      const name = tokens[2];
      if (name?.kind === "identifier" && name.quoted !== true)
        tokens[2] = { ...name, text: name.text.toLowerCase() };
    }
    if (!isTriggerDdl) rejectSemicolons(tokens);
    if (
      keyword === "BEGIN" ||
      keyword === "START" ||
      keyword === "COMMIT" ||
      keyword === "END" ||
      keyword === "ROLLBACK" ||
      keyword === "ABORT" ||
      keyword === "SAVEPOINT" ||
      keyword === "RELEASE"
    ) {
      return parseTransactionStatement(keyword, tokens);
    }
    if (keyword === "TRUNCATE") return parseTruncateStatement(tokens);
    if (keyword === "SET" || keyword === "RESET") return parseSettingStatement(keyword, tokens);
    if (keyword === "SHOW") {
      const name = tokens[1];
      if (name?.kind !== "identifier" || (tokens[2]?.kind !== "eof" && tokens[2]?.text !== ".")) {
        throw new TypeError("SHOW takes one setting name");
      }
      const setting = tokens
        .slice(1)
        .filter((token) => token.kind !== "eof")
        .map((token) => token.text)
        .join("");
      return { kind: "show", name: setting };
    }
    if (keyword === "MERGE") {
      parser = new Parser(tokens, text, false, legacy);
      const statement = parser.parseMerge();
      if (parser.parameterCount > 0) {
        statement.parameterCount = parser.parameterCount;
        if (recordDeclaredTypes) {
          rememberNamedPlaceholders(statement, namedPlaceholdersFromTokens(tokens));
        }
      }
      return statement;
    }
    if (keyword === "INSERT" || keyword === "UPDATE" || keyword === "DELETE") {
      parser = new Parser(tokens, "", false, legacy);
      const statement = parser.parseMutation(keyword);
      if (parser.parameterCount > 0) {
        statement.parameterCount = parser.parameterCount;
        if (recordDeclaredTypes) {
          rememberNamedPlaceholders(statement, namedPlaceholdersFromTokens(tokens));
        }
      }
      return statement;
    }
    if (keyword === "CREATE") {
      if (isTriggerDdl) return parseCreateTrigger(text, tokens, legacy);
      // TEMP, TEMPORARY, UNLOGGED, GLOBAL, LOCAL: every table here lives in one database with
      // one durability, so the persistence modifiers document intent and change nothing.
      while (
        tokens[1]?.kind === "identifier" &&
        ["TEMP", "TEMPORARY", "UNLOGGED", "GLOBAL", "LOCAL"].includes(tokens[1].text.toUpperCase())
      ) {
        tokens.splice(1, 1);
      }
      second = tokens[1];
      if (second?.kind === "identifier" && second.text.toUpperCase() === "TYPE") {
        const name = tokens[2];
        if (name?.kind !== "identifier") throw new TypeError("CREATE TYPE needs a name");
        const as = tokens[3];
        const enumToken = tokens[4];
        if (
          as?.kind !== "identifier" ||
          as.text.toUpperCase() !== "AS" ||
          enumToken?.kind !== "identifier" ||
          enumToken.text.toUpperCase() !== "ENUM" ||
          tokens[5]?.text !== "("
        ) {
          throw new TypeError("CREATE TYPE supports AS ENUM (...)");
        }
        const values: string[] = [];
        let index = 6;
        for (;;) {
          const value = tokens[index];
          if (value?.kind !== "string") throw new TypeError("ENUM values must be string literals");
          values.push(value.text);
          index += 1;
          if (tokens[index]?.text === ")") break;
          if (tokens[index]?.text !== ",") throw new TypeError("Expected comma in ENUM values");
          index += 1;
        }
        if (tokens[index + 1]?.kind !== "eof") throw new TypeError("Unexpected input after ENUM");
        return {
          kind: "create-enum",
          name: recordDeclaredTypes && name.quoted !== true ? name.text.toLowerCase() : name.text,
          values,
        };
      }
      if (second?.kind === "identifier" && second.text.toUpperCase() === "SEQUENCE") {
        const name = tokens[2];
        if (name?.kind !== "identifier") throw new TypeError("CREATE SEQUENCE needs a name");
        if (tokens[3]?.kind !== "eof") {
          throw new TypeError("CREATE SEQUENCE options are not supported yet");
        }
        return {
          kind: "create-sequence",
          name: recordDeclaredTypes && name.quoted !== true ? name.text.toLowerCase() : name.text,
        };
      }
      const viewAt = second?.text.toUpperCase() === "OR" ? 3 : 1;
      if (tokens[viewAt]?.kind === "identifier" && tokens[viewAt].text.toUpperCase() === "VIEW") {
        return parseCreateView(text, tokens, viewAt === 3, legacy);
      }
      parser = new Parser(tokens, text, false, legacy);
      if (
        second?.kind === "identifier" &&
        (second.text.toUpperCase() === "INDEX" || second.text.toUpperCase() === "UNIQUE")
      ) {
        return parser.parseCreateIndex();
      }
      const statement = parser.parseCreateTable();
      if (parser.parameterCount > 0) {
        statement.parameterCount = parser.parameterCount;
        if (recordDeclaredTypes) {
          rememberNamedPlaceholders(statement, namedPlaceholdersFromTokens(tokens));
        }
      }
      return statement;
    }
    if (keyword === "ALTER") {
      parser = new Parser(tokens, text, false, legacy);
      return parser.parseAlterTable();
    }
    if (keyword === "DROP") {
      if (
        recordDeclaredTypes &&
        second?.kind === "identifier" &&
        (second.text.toUpperCase() === "TYPE" || second.text.toUpperCase() === "SEQUENCE")
      ) {
        // Reuse the identifier/IF EXISTS/RESTRICT grammar without changing the shipped DTO.
        tokens[1] = { ...second, text: "TABLE" };
        const at = tokens[2]?.text.toUpperCase() === "IF" ? 4 : 2,
          named = tokens[at];
        if (named?.kind === "identifier" && named.quoted !== true)
          tokens[at] = { ...named, text: named.text.toLowerCase() };
        parser = new Parser(tokens, text, false, legacy);
        const statement = parser.parseDropTable();
        rememberCatalogDrop(statement, second.text.toUpperCase() === "TYPE" ? "type" : "sequence");
        return statement;
      }
      if (second?.kind === "identifier" && second.text.toUpperCase() === "VIEW") {
        parser = new Parser(tokens, "", false, legacy);
        return parser.parseDropView();
      }
      const name = tokens[2];
      if (isTriggerDdl && name?.kind === "identifier" && tokens[3]?.kind === "eof") {
        return { kind: "drop-trigger", name: name.text };
      }
      if (second?.kind === "identifier" && second.text.toUpperCase() === "TABLE") {
        parser = new Parser(tokens, "", false, legacy);
        return parser.parseDropTable();
      }
      if (second?.kind === "identifier" && second.text.toUpperCase() === "INDEX") {
        parser = new Parser(tokens, "", false, legacy);
        return parser.parseDropIndex();
      }
      throw new TypeError("DROP supports: DROP TABLE, DROP VIEW, DROP INDEX, DROP TRIGGER");
    }
    if (keyword === "WITH") {
      parser = new Parser(tokens, "", false, legacy);
      const statement = parser.parseStatementWithCtes();
      if (statement !== undefined) {
        if (parser.parameterCount > 0) {
          statement.parameterCount = parser.parameterCount;
          if (recordDeclaredTypes) {
            rememberNamedPlaceholders(statement, namedPlaceholdersFromTokens(tokens));
          }
        }
        return statement;
      }
      // Plain WITH ... SELECT: fall through to the ordinary query route below.
      parser = undefined;
    }
    const plan = compileQueryInternal(text, {}, legacy);
    return plan.parameterCount === undefined
      ? { kind: "select", sql: text }
      : { kind: "select", sql: text, parameterCount: plan.parameterCount };
  } catch (error) {
    throwLocated(error, offset, parser?.span ?? { start: 0, end: text.length });
  }
}

/**
 * Evaluates an expression against several named rows — the shape MERGE works in, where one
 * condition or assignment reads the target and the source at once.
 */
export function evaluateJoinedRowExpression(
  expression: Expression,
  rows: Readonly<Record<string, DatabaseRow | undefined>>,
): QueryValue {
  return asQueryValue(evaluate(expression, { ...rows }));
}

/** Evaluates an expression against one row, for UPDATE SET assignment computation. */
export function evaluateRowExpression(
  expression: Expression,
  alias: string,
  row: DatabaseRow,
): QueryValue {
  return asQueryValue(evaluate(expression, { [alias]: row }));
}

interface SubqueryResolutionStep {
  /** The uncorrelated block to execute; earlier steps have already substituted inside it. */
  readonly block: CompiledQuery;
  /** Replaces the subquery node with the executed result as literals. */
  substitute(result: QueryResult): void;
}

/**
 * Wraps one value from an executed subquery block as a substituted literal. Block results are
 * internal: domain values keep their tags and protected text keeps its wrapper. The literal must
 * say so — an unmarked string literal is re-protected as user text at evaluation, which both
 * leaks the internal tag into the outer result and makes equality against internal column
 * values never match (T694: `WHERE amount = (SELECT amount ...)` on a NUMERIC column returned
 * no rows). Carrying the block's column domain also keeps the outer result's domain metadata.
 */
function substitutedResultLiteral(
  value: QueryValue | undefined,
  sqlDomain: SqlDomain | null | undefined,
): Expression {
  return {
    kind: "literal",
    value: value ?? null,
    ...(typeof value === "string" ? { internalSqlValue: true as const } : {}),
    ...(sqlDomain === null || sqlDomain === undefined ? {} : { sqlDomain }),
  };
}

/**
 * Clones a plan and returns its subquery sites in post-order: executing each step's block and
 * substituting its result leaves the returned plan free of subquery nodes. A scalar subquery must
 * select one column and return at most one row (empty is NULL); an IN subquery must select one
 * column and becomes a literal membership list. Correlated references fail inside the subquery's
 * own scope as unknown aliases.
 */
export function subqueryResolutionSteps(plan: CompiledQuery): {
  plan: CompiledQuery;
  steps: SubqueryResolutionStep[];
} {
  if (!blockHasSubqueries(plan)) return { plan, steps: [] };
  const clone = clonePlanRoot(plan);
  const steps: SubqueryResolutionStep[] = [];
  const rewrite = (expression: Expression, replace: (next: Expression) => void): void => {
    if (expression.kind === "subquery") {
      collectBlock(expression.block);
      steps.push({
        block: expression.block,
        substitute(result) {
          if (result.columns.length !== 1) {
            throw new TypeError("A scalar subquery must select exactly one column");
          }
          if (result.rows.length > 1) {
            throw new TypeError(`A scalar subquery returned ${String(result.rows.length)} rows`);
          }
          replace(
            substitutedResultLiteral(
              result.rows[0]?.[result.columns[0] ?? ""],
              result.columnDomains[0],
            ),
          );
        },
      });
      return;
    }
    if (expression.kind === "binary") {
      rewrite(expression.left, (next) => (expression.left = next));
      rewrite(expression.right, (next) => (expression.right = next));
      return;
    }
    if (expression.kind === "call") {
      expression.arguments.forEach((argument, index) => {
        rewrite(argument, (next) => (expression.arguments[index] = next));
      });
      return;
    }
    if (expression.kind === "list") {
      expression.items.forEach((item, index) => {
        rewrite(item, (next) => (expression.items[index] = next));
      });
      return;
    }
    if (expression.kind === "logical") {
      rewrite(expression.left, (next) => (expression.left = next));
      rewrite(expression.right, (next) => (expression.right = next));
      return;
    }
    if (expression.kind === "not") {
      rewrite(expression.operand, (next) => (expression.operand = next));
      return;
    }
    if (expression.kind === "case") {
      for (const branch of expression.branches) {
        rewrite(branch.when, (next) => (branch.when = next));
        rewrite(branch.then, (next) => (branch.then = next));
      }
      const otherwise = expression.otherwise;
      if (otherwise !== undefined) rewrite(otherwise, (next) => (expression.otherwise = next));
      return;
    }
    if (expression.kind === "exists") {
      collectBlock(expression.block);
      const negated = expression.negated;
      steps.push({
        block: expression.block,
        substitute(result) {
          replace({
            kind: "literal",
            value: negated ? result.rows.length === 0 : result.rows.length > 0,
          });
        },
      });
      return;
    }
    if (expression.kind === "condition") {
      rewrite(expression.left, (next) => (expression.left = next));
      const right = expression.right;
      if (
        (expression.operator === "IN" ||
          expression.operator === "NOT IN" ||
          parseQuantified(expression.operator) !== undefined) &&
        right.kind === "subquery"
      ) {
        collectBlock(right.block);
        steps.push({
          block: right.block,
          substitute(result) {
            if (result.columns.length !== 1) {
              throw new TypeError("An IN subquery must select exactly one column");
            }
            expression.right = {
              kind: "list",
              items: result.rows.map((row) =>
                substitutedResultLiteral(row[result.columns[0] ?? ""], result.columnDomains[0]),
              ),
            };
          },
        });
        return;
      }
      rewrite(expression.right, (next) => (expression.right = next));
    }
  };
  const collectBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, collectBlock);
    for (const item of block.select) {
      rewrite(item.expression, (next) => (item.expression = next));
    }
    block.groupBy.forEach((expression, index) => {
      rewrite(expression, (next) => (block.groupBy[index] = next));
    });
    for (const predicate of [...block.predicates, ...block.having]) {
      rewrite(predicate.left, (next) => (predicate.left = next));
      const right = predicate.right;
      if (
        (predicate.operator === "IN" ||
          predicate.operator === "NOT IN" ||
          parseQuantified(predicate.operator) !== undefined) &&
        right.kind === "subquery"
      ) {
        collectBlock(right.block);
        steps.push({
          block: right.block,
          substitute(result) {
            if (result.columns.length !== 1) {
              throw new TypeError("An IN subquery must select exactly one column");
            }
            predicate.right = {
              kind: "list",
              items: result.rows.map((row) =>
                substitutedResultLiteral(row[result.columns[0] ?? ""], result.columnDomains[0]),
              ),
            };
          },
        });
        continue;
      }
      rewrite(predicate.right, (next) => (predicate.right = next));
    }
    for (const order of block.orderBy) {
      rewrite(order.expression, (next) => (order.expression = next));
    }
  };
  collectBlock(clone);
  return { plan: clone, steps };
}

export function containsSubquery(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") return true;
  return someChildExpression(expression, containsSubquery);
}

export function blockHasSubqueries(plan: CompiledQuery): boolean {
  const expressionHas = containsSubquery;
  const blockHas = (block: CompiledQuery): boolean =>
    block.select.some((item) => expressionHas(item.expression)) ||
    block.groupBy.some(expressionHas) ||
    [...block.predicates, ...block.having].some(
      (predicate) => expressionHas(predicate.left) || expressionHas(predicate.right),
    ) ||
    block.joins.some(
      (join) =>
        join.lateral === true ||
        (join.on !== undefined && expressionHas(join.on)) ||
        expressionHas(join.left) ||
        expressionHas(join.right),
    ) ||
    block.orderBy.some((order) => expressionHas(order.expression)) ||
    someNestedBlock(block, blockHas);
  return blockHas(plan);
}

/** True when any `?`/`$n` placeholder remains anywhere in the expression tree. */
export function containsParameter(expression: Expression): boolean {
  if (expression.kind === "parameter") return true;
  if (expression.kind === "subquery" || expression.kind === "exists") {
    return blockHasParameters(expression.block);
  }
  return childExpressions(expression).some(containsParameter);
}

function blockHasParameters(block: CompiledQuery): boolean {
  if (
    block.limitParameter !== undefined ||
    block.offsetParameter !== undefined ||
    (block.limitValidationParameters?.length ?? 0) > 0 ||
    (block.offsetValidationParameters?.length ?? 0) > 0
  ) {
    return true;
  }
  const expressions: Expression[] = [];
  forEachBlockExpression(block, (expression) => expressions.push(expression));
  return expressions.some(containsParameter) || someNestedBlock(block, blockHasParameters);
}

export function validateParameters(
  count: number,
  params: readonly QueryParameter[] | undefined,
): void {
  const given = params?.length ?? 0;
  if (given !== count) {
    throw new TypeError(
      `This statement takes ${String(count)} parameter${count === 1 ? "" : "s"}, got ${String(given)}`,
    );
  }
  params?.forEach((value, index) => {
    const label = `$${String(index + 1)}`;
    if (value === null || typeof value === "boolean" || typeof value === "string") return;
    if (typeof value === "number") {
      if (!Number.isFinite(value)) {
        throw new TypeError(`Parameter ${label} must be a finite number`);
      }
      return;
    }
    if (value instanceof Date) {
      if (!Number.isFinite(dateMilliseconds(value))) {
        throw new TypeError(`Parameter ${label} must be a valid date`);
      }
      return;
    }
    // An array's members are checked where it binds: only ANY and ALL take one.
    if (Array.isArray(value)) return;
    throw new TypeError(`Parameter ${label} must be null, boolean, number, string, or Date`);
  });
}

function bindExpression(expression: Expression, values: readonly QueryParameter[]): Expression {
  if (expression.kind === "parameter") {
    return { kind: "literal", value: scalarParameter(values, expression.index) };
  }
  if (expression.kind === "fts" && expression.queryParameter !== undefined) {
    const value = values[expression.queryParameter] ?? null;
    if (typeof value !== "string") {
      throw new TypeError("A full-text search query parameter must be a string");
    }
    validateFtsQuery(value);
    expression.query = value;
    delete expression.queryParameter;
    return expression;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") {
    bindBlock(expression.block, values);
    return expression;
  }
  if (expression.kind === "condition") {
    bindPredicate(expression, values);
    return expression;
  }
  if (expression.kind === "binary" || expression.kind === "logical") {
    expression.left = bindExpression(expression.left, values);
    expression.right = bindExpression(expression.right, values);
    if (
      expression.kind === "binary" &&
      expression.integer === true &&
      !integerTypedExpression(
        expression,
        () => true,
        () => true,
      )
    ) {
      // Binding a fractional parameter can invalidate a constant partner's integer inference.
      // Columns remain optimistic here; catalog binding resolves their actual types later.
      delete expression.integer;
    }
    return expression;
  }
  if (expression.kind === "call") {
    expression.arguments = expression.arguments.map((argument) => bindExpression(argument, values));
    const argument = expression.arguments[0];
    if (
      expression.integerArgument === true &&
      argument !== undefined &&
      !integerTypedExpression(
        argument,
        () => true,
        () => true,
      )
    ) {
      delete expression.integerArgument;
    }
    for (const order of expression.aggregateOrderBy ?? []) {
      order.expression = bindExpression(order.expression, values);
    }
    return expression;
  }
  if (expression.kind === "list") {
    expression.items = expression.items.map((item) => bindExpression(item, values));
    return expression;
  }
  if (expression.kind === "not") {
    expression.operand = bindExpression(expression.operand, values);
    return expression;
  }
  if (expression.kind === "case") {
    for (const branch of expression.branches) {
      branch.when = bindExpression(branch.when, values);
      branch.then = bindExpression(branch.then, values);
    }
    if (expression.otherwise !== undefined) {
      expression.otherwise = bindExpression(expression.otherwise, values);
    }
    return expression;
  }
  if (expression.kind === "window") {
    return mapWindowExpression(expression, (part) => bindExpression(part, values), true);
  }
  return expression;
}

/** One placeholder's value where a scalar is required; an array binds only under ANY/ALL. */
function scalarParameter(values: readonly QueryParameter[], index: number): QueryValue {
  const value = values[index] ?? null;
  if (Array.isArray(value)) {
    throw new TypeError(
      `Parameter $${String(index + 1)} is an array; an array binds only as the operand of ANY or ALL, as in = ANY($${String(index + 1)})`,
    );
  }
  return value as QueryValue;
}

/**
 * Binds one comparison. `x op ANY($n)` and `x op ALL($n)` take their array here: the members
 * become a literal list, and `= ANY` / `<> ALL` become IN / NOT IN, so the bound plan is exactly
 * the one an IN list with the same values produces and takes every IN fast path — key and
 * secondary-index lookups, zone-map pruning, the vectorized membership kernel. A NULL array
 * compares to NULL, as in PostgreSQL. `$n::type[]` casts each member.
 */
function bindPredicate(
  predicate: { left: Expression; operator: PredicateOperator; right: Expression },
  values: readonly QueryParameter[],
): void {
  predicate.left = bindExpression(predicate.left, values);
  const quantified = parseQuantified(predicate.operator);
  if (quantified !== undefined) {
    const right = predicate.right;
    const cast =
      right.kind === "call" &&
      right.name === "CAST" &&
      right.arguments[0]?.kind === "parameter" &&
      right.arguments[1]?.kind === "literal" &&
      typeof right.arguments[1].value === "string"
        ? right.arguments[1].value
        : undefined;
    const parameter =
      cast === undefined ? right : right.kind === "call" ? right.arguments[0] : right;
    if (parameter?.kind === "parameter") {
      const bound = bindQuantifiedArray(
        predicate.operator,
        values[parameter.index] ?? null,
        parameter.index,
      );
      predicate.operator = bound.operator;
      predicate.right =
        bound.members === null
          ? { kind: "literal", value: null }
          : {
              kind: "list",
              items: bound.members.map((member) => arrayMemberLiteral(member, cast)),
            };
      return;
    }
  }
  predicate.right = bindExpression(predicate.right, values);
}

/**
 * What `x op ANY($n)` / `x op ALL($n)` becomes once its array is known: the comparison over the
 * array's members, `= ANY` and `<> ALL` spelled IN and NOT IN, or the bare comparison against
 * NULL (members null) for a NULL array. Shared with the prepared-plan binder.
 */
export function bindQuantifiedArray(
  operator: PredicateOperator,
  value: QueryParameter,
  index: number,
): { operator: PredicateOperator; members: readonly QueryValue[] | null } {
  const quantified = parseQuantified(operator);
  if (quantified === undefined) throw new TypeError(`Not a quantified comparison: ${operator}`);
  const members = arrayParameterMembers(value, index);
  if (members === null) return { operator: quantified.comparison, members: null };
  if (quantified.comparison === "=" && quantified.quantifier === "any") {
    return { operator: "IN", members };
  }
  if (
    (quantified.comparison === "<>" || quantified.comparison === "!=") &&
    quantified.quantifier === "all"
  ) {
    return { operator: "NOT IN", members };
  }
  return { operator, members };
}

/** The members of an array placeholder: a JavaScript array, or Minnow's JSON array text. */
function arrayParameterMembers(value: QueryParameter, index: number): readonly QueryValue[] | null {
  const label = `$${String(index + 1)}`;
  if (value === null) return null;
  let members: readonly unknown[];
  if (Array.isArray(value)) {
    members = value as readonly unknown[];
  } else if (typeof value === "string") {
    const text = arrayDomainText(
      normalizeSqlDomainValue({ kind: "array", element: "TEXT" }, value),
    );
    members = parseJson(text ?? "[]") as unknown[];
  } else {
    throw new TypeError(`Parameter ${label} must be an array for ANY or ALL`);
  }
  return members.map((member, position) => {
    if (
      member === null ||
      typeof member === "boolean" ||
      typeof member === "string" ||
      (typeof member === "number" && Number.isFinite(member)) ||
      (member instanceof Date && Number.isFinite(dateMilliseconds(member)))
    ) {
      return member;
    }
    if (Array.isArray(member)) {
      throw new TypeError(`Parameter ${label} must be a one-dimensional array`);
    }
    throw new TypeError(
      `Parameter ${label}[${String(position)}] must be null, boolean, finite number, string, or valid Date`,
    );
  });
}

/** One bound array member as a literal, cast to `$n::type[]`'s element type when one is given. */
function arrayMemberLiteral(member: QueryValue, cast: string | undefined): Expression {
  if (cast === undefined) return { kind: "literal", value: member };
  // `::text[]` members are ordinary text: drop the explicit-TEXT wrapper the cast adds, so
  // they compare and hash exactly as the plain strings an IN list would hold.
  const value = asQueryValue(externalSqlTextValue(scalarFunctionValue("CAST", [member, cast])));
  if (!isSqlDomainValue(value)) return { kind: "literal", value };
  const sqlDomain: SqlDomain | undefined = cast.startsWith("numeric:")
    ? { kind: "numeric" }
    : cast === "json" ||
        cast === "jsonb" ||
        cast === "uuid" ||
        cast === "date" ||
        cast === "time" ||
        cast === "interval"
      ? { kind: cast }
      : undefined;
  return {
    kind: "literal",
    value,
    internalSqlValue: true,
    ...(sqlDomain === undefined ? {} : { sqlDomain }),
  };
}

/**
 * Binds one block's own LIMIT/OFFSET placeholders into its fields, validating relocated ones.
 * Mutates the block: callers pass a copy, never the compile cache's plan.
 */
export function bindBlockLimits(block: CompiledQuery, values: readonly QueryParameter[]): void {
  if (block.limitParameter !== undefined) {
    block.limit = validateLimit(numeric(values[block.limitParameter] ?? null));
    delete block.limitParameter;
  }
  if (block.offsetParameter !== undefined) {
    block.offset = validateOffset(numeric(values[block.offsetParameter] ?? null));
    delete block.offsetParameter;
  }
  for (const index of block.limitValidationParameters ?? []) {
    validateLimit(numeric(values[index] ?? null));
  }
  for (const index of block.offsetValidationParameters ?? []) {
    validateOffset(numeric(values[index] ?? null));
  }
  delete block.limitValidationParameters;
  delete block.offsetValidationParameters;
}

function bindBlock(block: CompiledQuery, values: readonly QueryParameter[]): void {
  bindBlockLimits(block, values);
  for (const item of block.select) item.expression = bindExpression(item.expression, values);
  for (const predicate of [...block.predicates, ...block.having]) bindPredicate(predicate, values);
  block.groupBy = block.groupBy.map((expression) => bindExpression(expression, values));
  for (const order of block.orderBy) {
    order.expression = bindExpression(order.expression, values);
  }
  for (const join of block.joins) {
    join.left = bindExpression(join.left, values);
    join.right = bindExpression(join.right, values);
    if (join.on !== undefined) join.on = bindExpression(join.on, values);
    for (const hint of join.inputHints ?? []) {
      hint.left = bindExpression(hint.left, values);
      hint.right = bindExpression(hint.right, values);
    }
  }
  for (const source of [block.base, ...block.joins]) {
    if (source.derived !== undefined) bindBlock(source.derived, values);
    for (const member of source.union?.blocks ?? []) bindBlock(member, values);
    if (source.windowed !== undefined) {
      bindBlock(source.windowed.block, values);
      for (const window of source.windowed.windows) {
        const argument = source.windowed.block.select.find(
          (item) => item.alias === window.argumentAlias,
        )?.expression;
        if (
          window.integerArgument === true &&
          argument !== undefined &&
          !integerTypedExpression(
            argument,
            () => true,
            () => true,
          )
        )
          delete window.integerArgument;
      }
    }
    if (source.recursive !== undefined) {
      bindBlock(source.recursive.base, values);
      bindBlock(source.recursive.step, values);
      // A step bound to zero is refused as a written one is; the recursion would yield nothing.
      const step = source.recursive.base.select[2]?.expression;
      if (source.recursive.series !== undefined && step !== undefined && seriesStepIsZero(step)) {
        throw new TypeError("GENERATE_SERIES step size cannot equal zero");
      }
    }
  }
}

/**
 * A deep copy of a compiled plan, statement, or expression tree. Plans are plain data — objects,
 * arrays, primitives, and Date literals — so a direct recursive copy does what structuredClone
 * does at a fraction of its cost (structuredClone was a seventh of a point lookup). Anything the
 * plan is not expected to hold — a typed array, a Map, a class instance — falls back to
 * structuredClone for that value, so the copy is exact whatever arrives.
 */
/** Hard AST node ceiling for `clonePlanTree` so nested CTE self-joins cannot blow up O(2^k). */
const MAX_CLONED_AST_NODES = 1_000_000;

interface CloneBudget {
  remaining: number;
  readonly limit?: number;
  position?: number;
  length?: number;
}

let activeCloneBudget: CloneBudget | null = null;
let rewriteCloneBudget: CloneBudget | null = null;

/** Runs `fn` under a cumulative AST-node clone budget across every `clonePlanTree` call. */
export function withPlanCloneBudget<T>(maxNodes: number, fn: () => T): T {
  const previous = activeCloneBudget;
  const remaining = previous === null ? maxNodes : Math.min(previous.remaining, maxNodes);
  const current = { remaining, limit: maxNodes };
  activeCloneBudget = current;
  try {
    return fn();
  } finally {
    if (previous !== null) {
      const spent = remaining - current.remaining;
      previous.remaining -= Math.max(0, spent);
    }
    activeCloneBudget = previous;
  }
}

/**
 * Installs a statement-scoped AST-node clone budget that is only charged inside
 * `chargeRewriteClones(...)` (LATERAL and subquery decorrelation rewrites). Ordinary parsing,
 * CTE/view expansion, and bulk `VALUES`/`MERGE`/`INSERT` statements do not spend this budget.
 */
export function withRewriteCloneBudget<T>(maxNodes: number, fn: () => T): T {
  const previous = rewriteCloneBudget;
  const remaining = previous === null ? maxNodes : Math.min(previous.remaining, maxNodes);
  const current = { remaining, limit: maxNodes };
  rewriteCloneBudget = current;
  try {
    return fn();
  } finally {
    if (previous !== null) {
      const spent = remaining - current.remaining;
      previous.remaining -= Math.max(0, spent);
    }
    rewriteCloneBudget = previous;
  }
}

/** Activates the enclosing `withRewriteCloneBudget` (if any) for `clonePlanTree` calls inside `fn`. */
export function chargeRewriteClones<T>(fn: () => T): T {
  if (rewriteCloneBudget === null || activeCloneBudget !== null) return fn();
  const previous = activeCloneBudget;
  activeCloneBudget = rewriteCloneBudget;
  try {
    return fn();
  } finally {
    activeCloneBudget = previous;
  }
}

export function clonePlanTree<T>(value: T): T {
  return countedClone(
    value,
    activeCloneBudget ?? { remaining: MAX_CLONED_AST_NODES, limit: MAX_CLONED_AST_NODES },
  );
}

function countedClone<T>(value: T, budget: CloneBudget): T {
  const memo = new Map<object, unknown>();
  planCloneStats.clones += 1;
  try {
    return cloneTreeValue(value, memo, budget) as T;
  } finally {
    planCloneStats.nodes += memo.size;
  }
}

function clonePlanTreeBudgeted<T>(value: T, budget: CloneBudget, position = 0, length = 0): T {
  budget.position = position;
  budget.length = length;
  return countedClone(value, budget);
}

/** A whole-plan pass copy (the pass returns it in place of its input). Metered at its own size. */
/** Grouping-set arrays about to be rebuilt by a map: their slots are metered first. */
function chargedSets<T extends ReadonlyArray<readonly unknown[]>>(sets: T): T {
  if (copyMeterActive()) chargeSlotArrays(sets.map((set) => set.length));
  return sets;
}

function groupingSetSlots(sets: ReadonlyArray<readonly unknown[]>): number {
  let slots = 0;
  for (const set of sets) slots += set.length;
  return slots;
}

function bitCount(mask: number): number {
  let count = 0;
  for (let rest = mask; rest !== 0; rest &= rest - 1) count++;
  return count;
}

const discardedExistsByBlock = new WeakMap<object, CompiledQuery[]>();
/** Blocks made from an EXISTS subquery that is recorded whole (`markCheckedWhole`). */
const checkedWhole = new WeakSet<CompiledQuery>();

/** Records an EXISTS subquery whose projection or body was rewritten/shortcut by decorrelation
 * so native lowering still binds and typechecks it without executing it. */
export function recordDiscardedExists(owner: CompiledQuery, existsBlock: CompiledQuery): void {
  if (!recordDeclaredTypes || checkedWhole.has(owner)) return;
  const list = discardedExistsByBlock.get(owner);
  if (list === undefined) discardedExistsByBlock.set(owner, [existsBlock]);
  else list.push(existsBlock);
}

/**
 * `block` runs an EXISTS subquery that is recorded whole, with every EXISTS inside it. So those
 * need no record of their own on `block`: checking them twice at every level would double the
 * work with each level of nesting.
 */
export function markCheckedWhole(block: CompiledQuery): void {
  checkedWhole.add(block);
}

export function discardedExistsOf(owner: CompiledQuery): readonly CompiledQuery[] {
  return discardedExistsByBlock.get(owner) ?? [];
}

/** Replaces the recorded discarded EXISTS blocks on `owner` (e.g. after front-end preparation). */
export function replaceDiscardedExists(
  owner: CompiledQuery,
  blocks: readonly CompiledQuery[],
): void {
  if (blocks.length === 0) discardedExistsByBlock.delete(owner);
  else discardedExistsByBlock.set(owner, [...blocks]);
}

/** The copy is rewritten apart from its source, and so is what it still has to bind. */
function copyDiscardedExists(
  source: object,
  target: object,
  memo: Map<object, unknown>,
  budget?: CloneBudget,
): void {
  const list = discardedExistsByBlock.get(source);
  if (list !== undefined)
    discardedExistsByBlock.set(target, cloneTreeValue(list, memo, budget) as CompiledQuery[]);
}

const decorrelatedOriginByExpr = new WeakMap<object, Expression>();

/** Records the original correlated subquery AST on a decorrelated replacement expression. */
export function rememberDecorrelatedOrigin(expr: object, origin: Expression): void {
  if (!recordDeclaredTypes) return;
  decorrelatedOriginByExpr.set(expr, origin);
}

export function decorrelatedOriginOf(expr: object): Expression | undefined {
  return decorrelatedOriginByExpr.get(expr);
}

function copyDecorrelatedOrigin(
  source: object,
  target: object,
  memo: Map<object, unknown>,
  budget?: CloneBudget,
): void {
  const origin = decorrelatedOriginByExpr.get(source);
  if (origin !== undefined) {
    decorrelatedOriginByExpr.set(target, cloneTreeValue(origin, memo, budget) as Expression);
  }
}

/** On the source itself, so that a join made of one (`{ ...source, kind }`) keeps it. */
const EXPLICIT_ALIAS = Symbol("explicit alias");

/** Marks a FROM/JOIN source whose SQL carried an explicit table alias (PG `rte->alias != NULL`). */
export function markExplicitSourceAlias(source: object): void {
  (source as { [EXPLICIT_ALIAS]?: true })[EXPLICIT_ALIAS] = true;
}

/** The mark for a source as it is parsed. Only next/ reads it. */
function markWrittenAlias(source: object, alias: string | undefined): void {
  if (recordDeclaredTypes && alias !== undefined) markExplicitSourceAlias(source);
}

export function hasExplicitSourceAlias(source: object): boolean {
  return EXPLICIT_ALIAS in source;
}

function copyExplicitSourceAlias(source: object, target: object): void {
  if (hasExplicitSourceAlias(source)) markExplicitSourceAlias(target);
}

/** On the source itself, as `EXPLICIT_ALIAS` is. */
const CTE_READS = Symbol("CTE reads");
/** Whether PostgreSQL computes a CTE whole, where it does not inline it. */
interface CteReads {
  whole: boolean;
}

/** Marks a source that reads a CTE. All copies share `reads`: a later reference counts for each. */
function markCteReads(source: object, reads: CteReads | undefined): void {
  if (reads !== undefined) (source as { [CTE_READS]?: CteReads })[CTE_READS] = reads;
}

const cteReadsOf = (source: object) => (source as { [CTE_READS]?: CteReads })[CTE_READS];

/** Whether `source` reads a CTE that is MATERIALIZED, or that the statement reads more than once. */
export const readsWholeCte = (source: object): boolean => cteReadsOf(source)?.whole === true;

/** On the block itself, so that a block made of one (`{ ...block, limit }`) keeps it. */
const OF_EXISTS = Symbol("subquery of EXISTS");
/** Marks `block`, and the blocks that hold its select list where the parser wrapped them. */
function markOfExists(block: CompiledQuery): void {
  (block as { [OF_EXISTS]?: true })[OF_EXISTS] = true;
  const { alias, derived, windowed, union } = block.base;
  if (!isMinted(alias)) return;
  for (const inner of [derived, windowed?.block, ...(union?.blocks ?? [])])
    if (inner !== undefined) markOfExists(inner);
}
/** Whether `block` is the subquery of an EXISTS, or was made from one. */
export const isOfExists = (block: object): boolean => OF_EXISTS in block;

const mutationBaseExcludedJoinsByBlock = new WeakMap<object, number>();

/** Marks the first `count` joins of a synthetic UPDATE...FROM / DELETE...USING block so their
 * JOIN ON clauses exclude the mutation target (`block.base`) from lexical scope, as in PostgreSQL. */
export function markMutationBaseExcludedFromJoins(owner: CompiledQuery, count: number): void {
  if (count > 0) mutationBaseExcludedJoinsByBlock.set(owner, count);
}

export function mutationBaseExcludedJoinCount(owner: CompiledQuery): number {
  return mutationBaseExcludedJoinsByBlock.get(owner) ?? 0;
}

function copyMutationBaseExcludedJoins(source: object, target: object): void {
  const count = mutationBaseExcludedJoinsByBlock.get(source);
  if (count !== undefined) mutationBaseExcludedJoinsByBlock.set(target, count);
}

const commaJoinBoundaries = new WeakSet();

/** Marks a CROSS JOIN that originated from a comma-separated FROM/USING item, which starts a
 * fresh lexical join-tree scope in PostgreSQL (subsequent JOIN ON cannot see earlier items). */
export function markCommaJoinBoundary(join: JoinPlan): void {
  commaJoinBoundaries.add(join);
}

export function isCommaJoinBoundary(join: JoinPlan): boolean {
  return commaJoinBoundaries.has(join);
}

/** Joins the item to the sources before it: its condition now reads them. */
export function clearCommaJoinBoundary(join: JoinPlan): void {
  commaJoinBoundaries.delete(join);
}

function copyCommaJoinBoundary(source: object, target: object): void {
  if (commaJoinBoundaries.has(source)) commaJoinBoundaries.add(target);
}

export interface RecordedJoinScope {
  readonly expr: Expression;
  readonly visibleAliases: readonly string[];
  readonly hoisted?: true;
}

const recordedJoinScopesByOwner = new WeakMap<object, readonly RecordedJoinScope[]>();

/** Records parse-time JOIN ON expressions with the exact FROM aliases visible before flattening. */
export function recordJoinScopes(owner: object, scopes: readonly RecordedJoinScope[]): void {
  if (scopes.length > 0) recordedJoinScopesByOwner.set(owner, scopes);
}

export function recordedJoinScopesOf(owner: object): readonly RecordedJoinScope[] {
  return recordedJoinScopesByOwner.get(owner) ?? [];
}

/**
 * Drops the recorded ON conditions of `block` and of every query in it. Their names are checked
 * while the statement is bound. A part of its plan that is prepared again on its own holds
 * conditions the rewrites have changed since, and the records still have the old ones.
 */
export function forgetJoinScopes(block: CompiledQuery): void {
  recordedJoinScopesByOwner.delete(block);
  recordedJoinScopesByOwner.delete(block.base);
  forEachNestedBlock(block, forgetJoinScopes);
  const visit = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists")
      forgetJoinScopes(expression.block);
    else forEachChildExpression(expression, visit);
  };
  forEachBlockExpression(block, visit);
  discardedExistsOf(block).forEach(forgetJoinScopes);
}

function copyRecordedJoinScopes(source: object, target: object, memo: Map<object, unknown>): void {
  const scopes = recordedJoinScopesByOwner.get(source);
  if (scopes === undefined) return;
  recordedJoinScopesByOwner.set(
    target,
    scopes.map((scope) => ({
      expr: cloneTreeValue(scope.expr, memo) as Expression,
      visibleAliases: [...scope.visibleAliases],
      ...(scope.hoisted === true ? { hoisted: true as const } : {}),
    })),
  );
}

const joinLeftAliasesByJoin = new WeakMap<object, readonly string[]>();

/** Records the exact left-operand aliases visible to a NATURAL or USING join at parse time
 * (before parenthesized join flattening), so expansion never crosses paren or comma boundaries. */
export function markJoinLeftAliases(join: JoinPlan, aliases: readonly string[]): void {
  if (aliases.length > 0) joinLeftAliasesByJoin.set(join, aliases);
}

export function joinLeftAliasesOf(join: JoinPlan): readonly string[] | undefined {
  return joinLeftAliasesByJoin.get(join);
}

function copyJoinLeftAliases(source: object, target: object): void {
  const aliases = joinLeftAliasesByJoin.get(source);
  if (aliases !== undefined) joinLeftAliasesByJoin.set(target, [...aliases]);
}

const scopedAliasesByNode = new WeakMap<object, readonly string[]>();

/** Records the exact parse-time visible FROM aliases for a JOIN ON clause or hoisted predicate
 * before parenthesized joins are flattened, surviving clones and AND-splitting. */
export function markScopedAliases(node: object, aliases: readonly string[]): void {
  if (aliases.length > 0) scopedAliasesByNode.set(node, [...aliases]);
}

export function scopedAliasesOf(node: object): readonly string[] | undefined {
  return scopedAliasesByNode.get(node);
}

function copyScopedAliases(source: object, target: object): void {
  const aliases = scopedAliasesByNode.get(source);
  if (aliases !== undefined) scopedAliasesByNode.set(target, [...aliases]);
}

const mergedJoinColumnsByJoin = new WeakMap<object, readonly string[]>();
const mergedJoinExprsByJoin = new WeakMap<
  object,
  ReadonlyMap<string, { readonly alias: string; readonly expr: Expression }>
>();

/** Preserves the merged column list of a FULL USING/NATURAL join after `mergeJoinColumns`
 * rewrites it into an explicit `ON` condition so later correlation qualification still resolves
 * bare outer references to `COALESCE(left, right)`. */
export function markMergedJoinColumns(join: JoinPlan, names: readonly string[]): void {
  if (names.length > 0) mergedJoinColumnsByJoin.set(join, [...names]);
}

export function mergedJoinColumnsOf(join: JoinPlan): readonly string[] | undefined {
  return mergedJoinColumnsByJoin.get(join);
}

/** Records the resolved merged-column owner alias and expression computed by `mergeJoinColumns`
 * so later correlation qualification binds bare outer references to the same widened/coerced
 * expression as the outer query block. */
export function markMergedJoinExprs(
  join: JoinPlan,
  exprs: ReadonlyMap<string, { readonly alias: string; readonly expr: Expression }>,
): void {
  if (exprs.size > 0) mergedJoinExprsByJoin.set(join, exprs);
}

export function mergedJoinExprOf(
  join: JoinPlan,
  column: string,
): { readonly alias: string; readonly expr: Expression } | undefined {
  return mergedJoinExprsByJoin.get(join)?.get(column);
}

function copyMergedJoinColumns(source: object, target: object): void {
  const names = mergedJoinColumnsByJoin.get(source);
  if (names !== undefined) mergedJoinColumnsByJoin.set(target, [...names]);
  const exprs = mergedJoinExprsByJoin.get(source);
  if (exprs !== undefined) {
    const copied = new Map<string, { readonly alias: string; readonly expr: Expression }>();
    for (const [k, v] of exprs) copied.set(k, { alias: v.alias, expr: copyLowered(v.expr) });
    mergedJoinExprsByJoin.set(target, copied);
  }
}

const anonymousExpressionItems = new WeakSet();
const resolvedOrderTargets = new WeakSet();
const nonOutputOrderColumns = new WeakSet<Expression>();
const renamedOrderAliasTargets = new WeakMap<Expression, readonly string[]>();
const groupingMaskLiterals = new WeakSet<Expression>();
const explicitOrderDirections = new WeakSet();
const unboundedVarcharNodes = new WeakSet();
const orderVisibleAliases = new WeakMap<object, string>();

export type SyntheticProbeBlockKind =
  | "correlation-probes"
  | "correlation-probes-filtered"
  | "correlation-probe-filter"
  | "correlated-scalar-input-rows"
  | "lateral-prefix";

const syntheticProbeBlockKinds = new WeakMap<object, SyntheticProbeBlockKind>();

export function markSyntheticProbeBlock<T extends CompiledQuery>(
  block: T,
  kind: SyntheticProbeBlockKind,
): T {
  syntheticProbeBlockKinds.set(block, kind);
  return block;
}

export function syntheticProbeBlockKind(
  block: CompiledQuery | undefined,
): SyntheticProbeBlockKind | undefined {
  return block === undefined ? undefined : syntheticProbeBlockKinds.get(block);
}

export function isAnonymousExpressionItem(item: SelectItem): boolean {
  return anonymousExpressionItems.has(item);
}

export function markAnonymousExpressionItem(item: SelectItem): void {
  anonymousExpressionItems.add(item);
}

export function isResolvedOrderTarget(expression: Expression): boolean {
  return resolvedOrderTargets.has(expression);
}

export function markResolvedOrderTarget(expression: Expression): void {
  resolvedOrderTargets.add(expression);
}

export function isNonOutputOrderColumn(expression: Expression): boolean {
  return nonOutputOrderColumns.has(expression);
}

export function renamedOrderTargetsOf(expression: Expression): readonly string[] | undefined {
  return renamedOrderAliasTargets.get(expression);
}

export function hasExplicitOrderDirection(order: object): boolean {
  return explicitOrderDirections.has(order);
}

export function isUnboundedVarcharNode(node: object): boolean {
  return unboundedVarcharNodes.has(node);
}

export function orderVisibleOriginalAlias(item: SelectItem): string | undefined {
  return orderVisibleAliases.get(item);
}

function copyLateralColumnAliases(source: object, target: object): void {
  const probeKind = syntheticProbeBlockKinds.get(source);
  if (probeKind !== undefined) syntheticProbeBlockKinds.set(target, probeKind);
  if (anonymousExpressionItems.has(source)) anonymousExpressionItems.add(target);
  if (resolvedOrderTargets.has(source)) resolvedOrderTargets.add(target);
  if (nonOutputOrderColumns.has(source as Expression)) {
    nonOutputOrderColumns.add(target as Expression);
  }
  const renamedTargets = renamedOrderAliasTargets.get(source as Expression);
  if (renamedTargets !== undefined) {
    renamedOrderAliasTargets.set(target as Expression, renamedTargets);
  }
  if (groupingMaskLiterals.has(source as Expression)) {
    groupingMaskLiterals.add(target as Expression);
  }
  if (explicitOrderDirections.has(source)) explicitOrderDirections.add(target);
  if (unboundedVarcharNodes.has(source)) unboundedVarcharNodes.add(target);
  const originalAlias = orderVisibleAliases.get(source);
  if (originalAlias !== undefined) orderVisibleAliases.set(target, originalAlias);
}

export function clonePlanRoot<T>(value: T): T {
  return asTransientCopy(() => clonePlanTree(value));
}

/**
 * One expression copy that is lowered again on its own (an operand repeated by a desugaring).
 * Identical to `clonePlanTree` unless a private-rebuild copy meter is installed, which then
 * charges the copy and the IR it becomes before allocating (engine/copy-meter.ts).
 */
function copyLowered<T>(value: T): T {
  return asLoweredCopy(() => clonePlanTree(value));
}

/** The `structuredClone` copy of an ordered-set aggregate's sort expression, metered alike. */
function copyLoweredStructured<T>(value: T): T {
  return asLoweredCopy(() => {
    chargeSubtree(value);
    return structuredClone(value);
  });
}

/** Test-only counts of whole-plan copies and cloned AST nodes. */
export const planCloneStats = { clones: 0, nodes: 0 };

function cloneTreeValue(
  value: unknown,
  memo = new Map<object, unknown>(),
  budget?: CloneBudget,
): unknown {
  if (typeof value !== "object" || value === null) return value;
  const existing = memo.get(value);
  if (existing !== undefined) return existing;
  if (budget !== undefined && (budget.remaining -= 1) < 0) {
    throw new SqlCompileError(
      `SQL plan exceeds maximum AST size (${String(budget.limit ?? MAX_CLONED_AST_NODES)} nodes)`,
      budget.position ?? 0,
      budget.length ?? 0,
    );
  }
  if (value instanceof Date) {
    chargeNode(value);
    const copy = copyDate(value);
    memo.set(value, copy);
    if (recordDeclaredTypes) {
      const source = timestampLiteralSources.get(value);
      if (source !== undefined) timestampLiteralSources.set(copy, source);
    }
    return copy;
  }
  if (Array.isArray(value)) {
    chargeNode(value);
    const copy = new Array<unknown>(value.length);
    memo.set(value, copy);
    for (let index = 0; index < value.length; index += 1)
      copy[index] = cloneTreeValue(value[index], memo, budget);
    return copy;
  }
  const prototype = Object.getPrototypeOf(value) as unknown;
  if (prototype !== Object.prototype && prototype !== null) {
    chargeSubtree(value);
    const copy = structuredClone(value);
    memo.set(value, copy);
    return copy;
  }
  chargeNode(value);
  const copy: Record<string, unknown> = {};
  memo.set(value, copy);
  for (const key of Object.keys(value)) {
    const child = (value as Record<string, unknown>)[key];
    // Every copy of a reference to a shared CTE is a reference to that CTE.
    copy[key] = key === "cte" ? child : cloneTreeValue(child, memo, budget);
  }
  copyJsonCall(value, copy);
  copyIdentifierSource(value, copy);
  copyExplicitSourceAlias(value, copy);
  markCteReads(copy, cteReadsOf(value));
  if (isOfExists(value)) (copy as { [OF_EXISTS]?: true })[OF_EXISTS] = true;
  if (recordDeclaredTypes) {
    copyCatalogDeclarations(value, copy);
    copyDiscardedExists(value, copy, memo, budget);
    copyDecorrelatedOrigin(value, copy, memo, budget);
    copyNamedPlaceholders(value, copy);
    if (deferredDistinctOrderErrors.has(value)) deferredDistinctOrderErrors.add(copy);
  }
  copyMutationBaseExcludedJoins(value, copy);
  copyCommaJoinBoundary(value, copy);
  copyRecordedJoinScopes(value, copy, memo);
  copyJoinLeftAliases(value, copy);
  copyScopedAliases(value, copy);
  copyMergedJoinColumns(value, copy);
  copyLateralColumnAliases(value, copy);
  copyDatePart(value, copy);
  copyFrameOffset(value, copy);
  mapWindowInputs(
    value,
    copy,
    (expression) => cloneTreeValue(expression, memo, budget) as Expression,
  );
  copySeriesArgumentCount(value, copy);
  copyIntervalArithmeticSource(value, copy);
  return copy;
}

/**
 * Replaces every placeholder with its parameter value as a literal. The input plan is never
 * modified — plans come from the compile cache, so binding is copy-on-write. The parameter list
 * must match the statement's placeholder count exactly; a plan without placeholders passes
 * through untouched (and rejects a non-empty parameter list explicitly).
 */
export function bindPlanParameters(
  plan: CompiledQuery,
  params: readonly QueryParameter[] | undefined,
): CompiledQuery {
  const count = plan.parameterCount ?? 0;
  validateParameters(count, params);
  if (count === 0) return plan;
  const clone = clonePlanRoot(plan);
  bindBlock(clone, params ?? []);
  delete clone.parameterCount;
  annotatePlanIntegerDivision(clone);
  // A placeholder that has just become a Date literal can now take the range rewrite the
  // optimizer applies to literal calendar equalities at compile time.
  if (clone.optimized === true) rewriteBoundCalendarEqualities(clone);
  return clone;
}

function isParameterSlot(value: InsertValue): value is { parameter: number } {
  return (
    typeof value === "object" && value !== null && !(value instanceof Date) && "parameter" in value
  );
}

/** The mutation-statement counterpart of bindPlanParameters; SELECTs bind through their plan. */
export function bindStatementParameters(
  statement: CompiledStatement,
  params: readonly QueryParameter[] | undefined,
): CompiledStatement {
  const count = statement.parameterCount ?? 0;
  validateParameters(count, params);
  if (count === 0) return statement;
  if (statement.kind === "select") {
    throw new TypeError("SELECT parameters bind through the query pipeline, not the statement");
  }
  if (
    statement.kind === "create-table" ||
    statement.kind === "create-enum" ||
    statement.kind === "create-sequence" ||
    statement.kind === "create-trigger" ||
    statement.kind === "drop-trigger"
  ) {
    throw new TypeError("DDL statements take no parameters");
  }
  const values = params ?? [];
  const clone = clonePlanRoot(statement);
  delete clone.parameterCount;
  if (clone.kind === "insert") {
    if (clone.query !== undefined) bindBlock(clone.query, values);
    clone.rows = clone.rows.map((row) =>
      row.map((value) =>
        isParameterSlot(value) ? scalarParameter(values, value.parameter) : value,
      ),
    );
    if (clone.onConflict?.assignments !== undefined) {
      for (const assignment of clone.onConflict.assignments) {
        assignment.expression = bindExpression(assignment.expression, values);
      }
    }
    if (clone.onConflict?.where !== undefined) {
      clone.onConflict.where = bindExpression(clone.onConflict.where, values);
    }
    bindReturningItems(clone.returningItems, values);
    return clone;
  }
  if (
    clone.kind === "drop-table" ||
    clone.kind === "create-view" ||
    clone.kind === "drop-view" ||
    clone.kind === "transaction"
  ) {
    return clone;
  }
  if (clone.kind === "merge") {
    clone.on = bindExpression(clone.on, values);
    for (const branch of clone.branches) {
      if (branch.condition !== undefined)
        branch.condition = bindExpression(branch.condition, values);
      if (branch.action.kind === "update") {
        for (const assignment of branch.action.assignments) {
          assignment.expression = bindExpression(assignment.expression, values);
        }
      } else if (branch.action.kind === "insert") {
        branch.action.values = branch.action.values.map((value) => bindExpression(value, values));
      }
    }
    return clone;
  }
  if (clone.kind === "create-table-as") {
    bindBlock(clone.query, values);
    return clone;
  }
  if (clone.kind !== "update" && clone.kind !== "delete") return clone;
  if (clone.kind === "update") {
    for (const assignment of clone.assignments) {
      assignment.expression = bindExpression(assignment.expression, values);
    }
  }
  for (const predicate of clone.predicates) bindPredicate(predicate, values);
  bindReturningItems(clone.returningItems, values);
  return clone;
}

/** RETURNING expression items share the statement's placeholder numbering with its predicates. */
function bindReturningItems(
  items: ReturningItem[] | undefined,
  values: readonly QueryParameter[],
): void {
  if (items === undefined) return;
  for (const item of items) item.expression = bindExpression(item.expression, values);
}

export type SqlColumnType = "boolean" | "number" | "string" | "datetime";

export interface SqlColumnSchema {
  name: string;
  /** An all-NULL expression awaiting a surrounding common SQL type. */
  unknown?: true;
  type: SqlColumnType;
  /** Exact SQL whole-number domain, physically stored as a safe JavaScript number. */
  integer?: true;
  /** Logical SQL domain when the stable physical representation alone is not semantic. */
  sqlDomain?: SqlDomain;
  /**
   * A datetime that is PostgreSQL's `timestamp` without time zone — a TIMESTAMP column, literal,
   * or cast — rather than an instant (`timestamptz`). Only its text differs.
   */
  withoutTimeZone?: true;
}

/**
 * Infers the typed output schema of one select block from typed source schemas. A column whose
 * type is still unknown (a bare NULL literal) carries that fact until a surrounding UNION or
 * expression provides context. Its all-null physical vector uses string storage meanwhile.
 */
export function inferBlockSchema(
  plan: CompiledQuery,
  schemas: ReadonlyMap<string, readonly SqlColumnSchema[]>,
): SqlColumnSchema[] {
  const sources = [plan.base, ...plan.joins];
  const multipleSources =
    sources.filter((source) => {
      const schema = schemas.get(source.table);
      return schema === undefined || schema.some((column) => !isMinted(column.name));
    }).length > 1;
  const wildcardSchema = (source: TableSource): SqlColumnSchema[] =>
    (schemas.get(source.table) ?? [])
      .filter((column) => !isMinted(column.name))
      .map((column) => ({
        name: multipleSources ? `${source.alias}.${column.name}` : column.name,
        type: column.type,
        ...(column.unknown === true ? { unknown: true as const } : {}),
        ...(column.integer === true ? { integer: true } : {}),
        ...(column.sqlDomain === undefined ? {} : { sqlDomain: column.sqlDomain }),
        ...(column.withoutTimeZone === true ? { withoutTimeZone: true as const } : {}),
      }));
  if (
    plan.select[0]?.expression.kind === "wildcard" &&
    plan.select[0].expression.table === undefined
  )
    return sources.flatMap(wildcardSchema);
  const resolveColumnType = (reference: string): SqlColumnType | "null" => {
    const parts = reference.split(".");
    if (parts.length === 2) {
      const source = sources.find(({ alias }) => alias === parts[0]);
      if (source === undefined) throw new TypeError(`Unknown table alias: ${parts[0] ?? ""}`);
      const column = (schemas.get(source.table) ?? []).find(({ name }) => name === parts[1]);
      if (column === undefined) throw new TypeError(`Unknown column: ${reference}`);
      return column.unknown === true ? "null" : column.type;
    }
    const matches = sources.flatMap((source) =>
      (schemas.get(source.table) ?? [])
        .filter(({ name }) => name === parts[0])
        .map((column) => (column.unknown === true ? ("null" as const) : column.type)),
    );
    if (matches.length !== 1) throw new TypeError(`Ambiguous or missing column: ${reference}`);
    return matches[0] ?? "string";
  };
  /** The one source column a reference names, qualified or not; undefined when not exactly one. */
  const resolveColumnSchema = (reference: string): SqlColumnSchema | undefined => {
    const parts = reference.split(".");
    if (parts.length === 2) {
      const source = sources.find(({ alias }) => alias === parts[0]);
      return source === undefined
        ? undefined
        : (schemas.get(source.table) ?? []).find(({ name }) => name === parts[1]);
    }
    const matches = sources.flatMap((source) =>
      (schemas.get(source.table) ?? []).filter(({ name }) => name === parts[0]),
    );
    return matches.length === 1 ? matches[0] : undefined;
  };
  const resolveColumnInteger = (reference: string): boolean =>
    resolveColumnSchema(reference)?.integer === true;
  const resolveColumnDomain = (reference: string): SqlDomain | undefined =>
    resolveColumnSchema(reference)?.sqlDomain;
  // `date - date` is an integer; a DATE column itself is not. A TIMESTAMP column is a timestamp
  // without time zone, whose text carries no `+00`.
  const resolveColumnDatetime = (reference: string): DatetimeTypeKind | undefined => {
    const column = resolveColumnSchema(reference);
    if (column?.withoutTimeZone === true) return "local";
    const domain = column?.sqlDomain?.kind;
    return domain === "date" || domain === "interval" ? domain : undefined;
  };
  const castDomain = (target: string): SqlDomain | undefined => {
    if (target.startsWith("numeric:")) {
      const [, precisionWord = "", scaleWord = ""] = target.split(":");
      const precision = precisionWord === "" ? undefined : Number(precisionWord);
      const scale = scaleWord === "" ? undefined : Number(scaleWord);
      return {
        kind: "numeric",
        ...(precision === undefined ? {} : { precision }),
        ...(scale === undefined ? {} : { scale }),
      };
    }
    if (
      target === "json" ||
      target === "jsonb" ||
      target === "uuid" ||
      target === "date" ||
      target === "time"
    ) {
      return { kind: target };
    }
    if (target === "interval") return { kind: "interval" };
    return undefined;
  };
  /**
   * The display scale one operand contributes to exact arithmetic, as PostgreSQL derives it: a
   * NUMERIC's declared or inferred scale, a plain constant's written fraction, an integer or
   * float column's zero. Undefined when the operand's scale is only known at run time.
   */
  const operandScale = (
    expression: Expression,
    domain: SqlDomain | undefined,
  ): number | undefined => {
    if (domain !== undefined) return domain.kind === "numeric" ? domain.scale : undefined;
    if (expression.kind === "literal") {
      return typeof expression.value === "number" && Number.isFinite(expression.value)
        ? decimalScaleOfNumber(expression.value)
        : undefined;
    }
    return expression.kind === "column" ? 0 : undefined;
  };
  /**
   * PostgreSQL's result scale for exact `+`, `-`, `%` (the larger operand scale) and `*` (their
   * sum); division selects its own scale from the values, so it carries none here.
   */
  const numericResultDomain = (
    operator: string,
    sides: ReadonlyArray<readonly [Expression, SqlDomain | undefined]>,
  ): SqlDomain => {
    const scales = sides.map(([expression, domain]) => operandScale(expression, domain));
    if (scales.some((scale) => scale === undefined)) return { kind: "numeric" };
    const known = scales as number[];
    return {
      kind: "numeric",
      scale: operator === "*" ? known.reduce((sum, scale) => sum + scale, 0) : Math.max(...known),
    };
  };
  const inferDomain = (expression: Expression): SqlDomain | undefined => {
    if (expression.kind === "literal") return expression.sqlDomain;
    if (expression.kind === "column") return resolveColumnDomain(expression.reference);
    if (expression.kind === "binary") {
      if (expression.operator === "||") return undefined;
      const temporal = binaryDatetimeKind(expression);
      if (temporal === "date") return { kind: "date" };
      if (temporal === "interval") return { kind: "interval" };
      if (temporal !== undefined) return undefined;
      const left = inferDomain(expression.left);
      const right = inferDomain(expression.right);
      if (left?.kind !== "numeric" && right?.kind !== "numeric") return undefined;
      if (expression.operator === "/") return { kind: "numeric" };
      return numericResultDomain(expression.operator, [
        [expression.left, left],
        [expression.right, right],
      ]);
    }
    if (expression.kind === "case") {
      const outcomes = [
        ...expression.branches.map((branch) => branch.then),
        ...(expression.otherwise === undefined ? [] : [expression.otherwise]),
      ];
      return outcomes.map(inferDomain).find((domain) => domain !== undefined);
    }
    if (expression.kind !== "call") return undefined;
    if (expression.name === "CURRENT_DATE") return { kind: "date" };
    if (expression.name === "ARRAY" || expression.name === "MINNOW_ARRAY_FROM_JSON") {
      let argument =
        expression.name === "ARRAY"
          ? expression.arguments[0]
          : expression.arguments[0]?.kind === "call"
            ? expression.arguments[0].arguments[0]
            : undefined;
      if (argument?.kind === "call" && argument.name === "MINNOW_ARRAY_ELEMENT")
        argument = argument.arguments[0];
      // A timestamp without time zone is still a TIMESTAMP element; only its text is marked.
      if (argument?.kind === "call" && argument.name === "MINNOW_TIMESTAMP_TEXT")
        argument = argument.arguments[0];
      const type = argument === undefined ? "string" : infer(argument);
      return {
        kind: "array",
        element:
          type === "number"
            ? "DOUBLE"
            : type === "boolean"
              ? "BOOLEAN"
              : type === "datetime"
                ? "TIMESTAMP"
                : "TEXT",
      };
    }
    const simple = simpleScalarFunctions.get(expression.name);
    if (simple?.returns === "date") return { kind: "date" };
    if (simple?.returns === "interval") return { kind: "interval" };
    if (expression.name === "CAST") {
      const target = expression.arguments[1];
      return target?.kind === "literal" && typeof target.value === "string"
        ? castDomain(target.value)
        : undefined;
    }
    if (
      expression.name === "JSON_ARRAYAGG" ||
      expression.name === "JSON_QUERY" ||
      expression.name === "JSON_OBJECT" ||
      expression.name === "JSON_ARRAY" ||
      expression.name === "TO_JSON" ||
      expression.name === "MINNOW_JSON_GET"
    ) {
      return { kind: "json" };
    }
    if (expression.name === "GEN_RANDOM_UUID") return { kind: "uuid" };
    if (expression.name === "ROUND" || expression.name === "TRUNC") {
      // PostgreSQL's numeric ROUND/TRUNC return NUMERIC at the requested scale; a literal digit
      // count becomes the result's display scale, a computed one leaves the value canonical.
      const input = inferDomain(expression.arguments[0] ?? { kind: "literal", value: null });
      if (input?.kind !== "numeric") return undefined;
      const digits = expression.arguments[1];
      return digits?.kind === "literal" &&
        typeof digits.value === "number" &&
        Number.isInteger(digits.value) &&
        digits.value > 0
        ? { kind: "numeric", scale: digits.value }
        : { kind: "numeric" };
    }
    if (expression.name === "ABS") {
      const input = inferDomain(expression.arguments[0] ?? { kind: "literal", value: null });
      return input?.kind === "numeric" ? input : undefined;
    }
    if (expression.name === "DIV") {
      return expression.arguments.some((argument) => inferDomain(argument)?.kind === "numeric")
        ? { kind: "numeric" }
        : undefined;
    }
    if (expression.name === "FLOOR" || expression.name === "CEIL" || expression.name === "SIGN") {
      const input = inferDomain(expression.arguments[0] ?? { kind: "literal", value: null });
      return input?.kind === "numeric" ? { kind: "numeric" } : undefined;
    }
    if (expression.name === "MOD") {
      const sides = expression.arguments.map(
        (argument) => [argument, inferDomain(argument)] as const,
      );
      return sides.some(([, domain]) => domain?.kind === "numeric")
        ? numericResultDomain("%", sides)
        : undefined;
    }
    if (expression.name === "DATE_ADD") return undefined;
    if (
      expression.name === "SUM" ||
      expression.name === "AVG" ||
      expression.name === "MIN" ||
      expression.name === "MAX" ||
      expression.name === "PERCENTILE_DISC" ||
      expression.name === "MODE" ||
      expression.name === "MINNOW_SINGLE_VALUE" ||
      expression.name === "COALESCE" ||
      expression.name === "NULLIF" ||
      expression.name === "GREATEST" ||
      expression.name === "LEAST"
    ) {
      return expression.arguments.map(inferDomain).find((domain) => domain !== undefined);
    }
    return undefined;
  };
  /** How datetime arithmetic sees one operand: its inferred type, refined by its domain. */
  const datetimeOperandKind = (expression: Expression): DatetimeOperandKind => {
    try {
      const type = infer(expression);
      if (type === "null") return "null";
      if (type === "datetime") return "datetime";
      if (type === "number") return "number";
      const domain = inferDomain(expression)?.kind;
      return domain === "date" ? "date" : domain === "interval" ? "interval" : "other";
    } catch {
      return "other";
    }
  };
  /** The result kind when PostgreSQL resolves this +/- as date or timestamp arithmetic. */
  const binaryDatetimeKind = (expression: Extract<Expression, { kind: "binary" }>) =>
    expression.operator === "+" || expression.operator === "-"
      ? datetimeArithmeticKind(
          expression.operator,
          datetimeOperandKind(expression.left),
          datetimeOperandKind(expression.right),
        )
      : undefined;
  /**
   * Whether a value-choosing expression (CASE, COALESCE, NULLIF, GREATEST, LEAST) mixes an
   * exact NUMERIC branch with a plain number one. PostgreSQL resolves that mix to NUMERIC, so
   * the output keeps the tagged string representation rather than failing as a type clash.
   */
  const exactNumericMix = (
    expression: Expression,
    left: SqlColumnType,
    right: SqlColumnType,
  ): boolean =>
    ((left === "string" && right === "number") || (left === "number" && right === "string")) &&
    inferDomain(expression)?.kind === "numeric";
  const infer = (expression: Expression): SqlColumnType | "null" => {
    if (expression.kind === "subquery" || expression.kind === "list") {
      throw new TypeError("Subqueries must be resolved before schema inference");
    }
    if (expression.kind === "parameter") {
      throw new TypeError("Parameters must be bound before schema inference");
    }
    if (expression.kind === "window") {
      throw new TypeError("Window functions must be desugared before schema inference");
    }
    if (
      expression.kind === "condition" ||
      expression.kind === "logical" ||
      expression.kind === "not" ||
      expression.kind === "exists"
    ) {
      return "boolean";
    }
    if (expression.kind === "case") {
      const outcomes = [
        ...expression.branches.map((branch) => branch.then),
        ...(expression.otherwise === undefined ? [] : [expression.otherwise]),
      ];
      let resolved: SqlColumnType | "null" = "null";
      for (const outcome of outcomes) {
        const type = infer(outcome);
        if (type === "null") continue;
        if (resolved !== "null" && resolved !== type) {
          if (exactNumericMix(expression, resolved, type)) {
            resolved = "string";
            continue;
          }
          throw new TypeError("CASE branches must produce one value type");
        }
        resolved = type;
      }
      return resolved;
    }
    if (expression.kind === "literal") {
      const value = expression.value;
      if (value === null) return "null";
      if (typeof value === "boolean") return "boolean";
      if (typeof value === "number") return "number";
      if (typeof value === "string") return "string";
      return "datetime";
    }
    if (expression.kind === "wildcard") return "number";
    if (expression.kind === "column") return resolveColumnType(expression.reference);
    if (expression.kind === "fts") {
      if (expression.columns !== "*") {
        for (const columnExpression of expression.columns) {
          if (columnExpression.kind !== "column") {
            throw new TypeError("Full-text search takes column references");
          }
          if (infer(columnExpression) === "boolean") {
            throw new TypeError(
              `Full-text search cannot search a boolean column: ${columnExpression.reference}`,
            );
          }
        }
      }
      return expression.op === "match" ? "boolean" : "number";
    }
    if (expression.kind === "binary") {
      if (expression.operator === "||") {
        // PostgreSQL's text || anynonarray: one side must be text, the other renders as text.
        const types = [expression.left, expression.right].map(infer);
        if (!types.some((type) => type === "string" || type === "null")) {
          throw new TypeError("|| requires a string operand");
        }
        return "string";
      }
      const temporal = binaryDatetimeKind(expression);
      if (temporal !== undefined) {
        // DATE and INTERVAL results are logical domains carried as strings.
        return temporal === "number" || temporal === "datetime" ? temporal : "string";
      }
      const exactNumeric = inferDomain(expression)?.kind === "numeric";
      for (const side of [expression.left, expression.right]) {
        const type = infer(side);
        if (type === "boolean" || (type === "string" && inferDomain(side)?.kind !== "numeric")) {
          throw new TypeError(`Arithmetic requires numeric operands: ${plan.sql}`);
        }
      }
      return exactNumeric ? "string" : "number";
    }
    if (expression.name === "COUNT" || expression.name === "PERCENTILE_CONT") {
      return "number";
    }
    if (expression.name === "SUM" || expression.name === "AVG") {
      return inferDomain(expression)?.kind === "numeric" ? "string" : "number";
    }
    if (
      expression.name === "ROUND" ||
      expression.name === "ABS" ||
      expression.name === "FLOOR" ||
      expression.name === "CEIL" ||
      expression.name === "MOD" ||
      expression.name === "DIV"
    ) {
      // Exact NUMERIC in, exact NUMERIC out: the value stays a tagged string.
      return inferDomain(expression)?.kind === "numeric" ? "string" : "number";
    }
    if (
      expression.name === "LENGTH" ||
      expression.name === "POWER" ||
      expression.name === "SQRT" ||
      expression.name === "INSTR" ||
      expression.name === "EXTRACT" ||
      expression.name === "OCTET_LENGTH" ||
      expression.name === "GROUPING" ||
      expression.name === "NEXTVAL" ||
      expression.name === "CURRVAL" ||
      expression.name === "RANDOM"
    ) {
      return "number";
    }
    if (expression.name === "MINNOW_ARRAY_AT") {
      const argument = expression.arguments[0];
      const domain = argument === undefined ? undefined : inferDomain(argument);
      if (domain?.kind !== "array") return "string";
      const element = domain.element.toUpperCase();
      return element === "DOUBLE PRECISION"
        ? "number"
        : (createTableTypeNames.get(element) ?? "string");
    }
    if (
      expression.name === "MINNOW_ARRAY_FROM_JSON" ||
      expression.name === "JSON_ARRAYAGG" ||
      expression.name === "STRING_AGG" ||
      expression.name === "JSON_VALUE" ||
      expression.name === "JSON_QUERY" ||
      expression.name === "JSON_OBJECT" ||
      expression.name === "JSON_ARRAY" ||
      expression.name === "TO_JSON" ||
      expression.name === "ARRAY" ||
      expression.name === "MINNOW_JSON_GET" ||
      expression.name === "MINNOW_JSON_GET_TEXT" ||
      expression.name === "MINNOW_TUPLE_KEY" ||
      expression.name === "MINNOW_COLLATE" ||
      expression.name === "GEN_RANDOM_UUID"
    ) {
      return "string";
    }
    if (
      expression.name === "JSON_EXISTS" ||
      expression.name === "IS_JSON" ||
      expression.name === "BOOL_AND" ||
      expression.name === "BOOL_OR"
    ) {
      return "boolean";
    }
    const simple = simpleScalarFunctions.get(expression.name);
    if (simple !== undefined) {
      if (simple.returns === "argument") {
        const argument = expression.arguments[0];
        return argument === undefined ? "null" : infer(argument);
      }
      if (simple.returns === "number" && inferDomain(expression)?.kind === "numeric") {
        return "string";
      }
      // DATE and INTERVAL results are logical domains carried as strings.
      return simple.returns === "date" || simple.returns === "interval" ? "string" : simple.returns;
    }
    if (expression.name === "DATE_TRUNC") return "datetime";
    if (expression.name === "DATE_ADD") return "datetime";
    if (expression.name === "CURRENT_DATE") return "string";
    if (expression.name === "CURRENT_TIMESTAMP") return "datetime";
    // LOCALTIME is the statement clock's canonical 'HH:MM:SS' text; explicit TIME values use
    // the same public representation while carrying a logical domain internally.
    if (expression.name === "LOCALTIME") return "string";
    if (
      expression.name === "NULLIF" ||
      expression.name === "GREATEST" ||
      expression.name === "LEAST"
    ) {
      // The output carries the arguments' common type, like COALESCE.
      let resolved: SqlColumnType | "null" = "null";
      for (const argument of expression.arguments) {
        const type = infer(argument);
        if (type === "null") continue;
        if (resolved !== "null" && resolved !== type) {
          if (exactNumericMix(expression, resolved, type)) {
            resolved = "string";
            continue;
          }
          throw new TypeError(`${expression.name} arguments must produce one value type`);
        }
        resolved = type;
      }
      return resolved;
    }
    if (expression.name === "CAST") {
      const target = expression.arguments[1];
      const word =
        target?.kind === "literal" && typeof target.value === "string" ? target.value : "";
      if (word === "number-integer") return "number";
      if (castDomain(word) !== undefined) return "string";
      if (word === "number" || word === "string" || word === "boolean" || word === "datetime") {
        return word;
      }
      throw new TypeError("CAST target must be a type name");
    }
    if (
      expression.name === "UPPER" ||
      expression.name === "LOWER" ||
      expression.name === "TRIM" ||
      expression.name === "LTRIM" ||
      expression.name === "RTRIM" ||
      expression.name === "REPLACE" ||
      expression.name === "SUBSTR" ||
      expression.name === "LPAD" ||
      expression.name === "RPAD" ||
      expression.name === "OVERLAY"
    ) {
      const argument = expression.arguments[0];
      if (argument !== undefined) {
        const type = infer(argument);
        if (type !== "string" && type !== "null") {
          throw new TypeError(`${expression.name} requires a string argument`);
        }
      }
      return "string";
    }
    if (expression.name === "COALESCE") {
      let resolved: SqlColumnType | "null" = "null";
      for (const argument of expression.arguments) {
        const type = infer(argument);
        if (type === "null") continue;
        if (resolved !== "null" && resolved !== type) {
          if (exactNumericMix(expression, resolved, type)) {
            resolved = "string";
            continue;
          }
          throw new TypeError("COALESCE arguments must produce one value type");
        }
        resolved = type;
      }
      return resolved;
    }
    const argument = expression.arguments[0];
    return argument === undefined ? "null" : infer(argument);
  };
  return plan.select.flatMap((item) => {
    if (item.expression.kind === "wildcard" && item.expression.table !== undefined) {
      const table = item.expression.table;
      const source = sources.find((candidate) => candidate.alias === table);
      if (source === undefined) throw new TypeError(`Unknown table for ${table}.*: ${table}`);
      return wildcardSchema(source);
    }
    const type = infer(item.expression);
    const sqlDomain = inferDomain(item.expression);
    if (type === "null") {
      // Folding a typed NULL keeps its domain. Only an untyped NULL awaits common-type
      // resolution; dropping the domain here changes casts and worker results after a rewrite.
      return [
        {
          name: item.alias,
          type: "string" as const,
          ...(sqlDomain === undefined ? { unknown: true as const } : { sqlDomain }),
        },
      ];
    }
    const integer = integerTypedExpression(
      item.expression,
      resolveColumnInteger,
      undefined,
      resolveColumnDatetime,
    );
    const withoutTimeZone =
      type === "datetime" && datetimeTypeKind(item.expression, resolveColumnDatetime) === "local";
    return [
      {
        name: item.alias,
        type,
        ...(integer ? { integer: true } : {}),
        ...(sqlDomain === undefined ? {} : { sqlDomain }),
        ...(withoutTimeZone ? { withoutTimeZone: true as const } : {}),
      },
    ];
  });
}

/** Best-effort logical domains for a public result without making execution a new typecheck. */
export function inferResultColumnDomains(
  plan: CompiledQuery,
  schemas: ReadonlyMap<string, readonly SqlColumnSchema[]>,
): Array<SqlDomain | null> {
  try {
    return inferBlockSchema(plan, schemas).map(({ sqlDomain }) => sqlDomain ?? null);
  } catch {
    return plan.select.flatMap((item) => {
      try {
        return inferBlockSchema({ ...plan, select: [item] }, schemas).map(
          ({ sqlDomain }) => sqlDomain ?? null,
        );
      } catch {
        return [null];
      }
    });
  }
}

/** Whether a final result can contain one of the engine's tagged string-domain values. */
export function queryResultNeedsExternalization(
  plan: CompiledQuery,
  schemas: ReadonlyMap<string, readonly SqlColumnSchema[]>,
): boolean {
  // This is only a result-boundary optimization flag, not a second typecheck. In particular,
  // PostgreSQL permits an untyped NULL output and Minnow historically permits heterogeneous CASE
  // results, so calling inferBlockSchema here would make execution stricter just because tagged
  // domains exist elsewhere in the engine. Be conservative instead: externalization is a cheap
  // prefix check, and only domain-bearing schemas or expressions pay it.
  const createsDomain = (expression: Expression): boolean => {
    if (expression.kind === "literal" && expression.internalSqlValue === true) return true;
    // A date shifted by days is a DATE, and a timestamp difference an INTERVAL.
    if (
      expression.kind === "binary" &&
      (expression.operator === "+" || expression.operator === "-")
    ) {
      return true;
    }
    if (expression.kind === "call") {
      if (expression.name === "ARRAY" || expression.name === "MINNOW_COLLATE") return true;
      if (expression.name === "CAST") {
        const target = expression.arguments[1];
        if (
          target?.kind === "literal" &&
          typeof target.value === "string" &&
          (target.value.startsWith("numeric:") ||
            ["json", "jsonb", "uuid", "date", "time", "interval"].includes(target.value))
        ) {
          return true;
        }
      }
    }
    return childExpressions(expression).some(createsDomain);
  };
  try {
    // Plain TEXT uses a protected execution-time wrapper when it happens to share the internal
    // domain namespace, so string outputs cross the same boundary as logical SQL domains.
    return inferBlockSchema(plan, schemas).some(
      (column) => column.type === "string" || column.sqlDomain !== undefined,
    );
  } catch {
    // This flag must not make execution stricter for historically accepted shapes such as an
    // untyped NULL or heterogeneous CASE. When exact inference cannot answer, scan if any source
    // or expression could carry an internal string; externalization itself remains copy-on-change.
    return (
      [...schemas.values()].some((columns) =>
        columns.some((column) => column.type === "string" || column.sqlDomain !== undefined),
      ) || plan.select.some(({ expression }) => createsDomain(expression))
    );
  }
}

export function referencedColumns(
  plan: CompiledQuery,
  schemas: ReadonlyMap<string, readonly string[]>,
): Map<string, string[]> {
  const sources = [plan.base, ...plan.joins];
  const sourceAliases = sources.map((source) => source.alias);
  if (new Set(sourceAliases).size !== sourceAliases.length)
    throw new TypeError("Table aliases must be unique");
  plan = unifyPlanGroupedReferences(plan, (tableName) => schemas.get(tableName));
  const aliases = new Map(sources.map((source) => [source.alias, source.table]));
  const requested = new Map<string, Set<string>>(
    sources.map((source) => [source.table, new Set<string>()]),
  );
  const outputAliases = new Set(plan.select.map((item) => item.alias));
  const expressions = [
    ...plan.select.map((item) => item.expression),
    ...plan.joins.flatMap((join) => [
      join.left,
      join.right,
      ...(join.on === undefined ? [] : [join.on]),
    ]),
    ...plan.predicates.flatMap((predicate) => [predicate.left, predicate.right]),
    ...plan.groupBy,
    ...plan.having.flatMap((predicate) => [predicate.left, predicate.right]),
  ];
  const collect = (expression: Expression, allowOutputAlias: boolean) => {
    for (const reference of expressionColumns(expression)) {
      if (allowOutputAlias && !reference.includes(".") && outputAliases.has(reference)) continue;
      const parts = reference.split(".");
      if (parts.length === 2) {
        const table = aliases.get(parts[0] ?? "");
        if (table === undefined) throw new TypeError(`Unknown table alias: ${parts[0] ?? ""}`);
        const column = parts[1] ?? "";
        if (!(schemas.get(table) ?? []).includes(column)) {
          throw new TypeError(`Unknown column: ${reference}`);
        }
        requested.get(table)?.add(column);
      } else {
        const column = parts[0] ?? "";
        const matches = sources.filter((source) =>
          (schemas.get(source.table) ?? []).includes(column),
        );
        if (matches.length !== 1) throw new TypeError(`Ambiguous or missing column: ${reference}`);
        requested.get(matches[0]?.table ?? "")?.add(column);
      }
    }
    if (expression.kind === "wildcard") {
      // A qualified wildcard reads only its own source's columns.
      const named = expression.table;
      for (const source of sources) {
        if (named !== undefined && source.alias !== named) continue;
        for (const column of schemas.get(source.table) ?? []) {
          // Storage may carry unspellable NUL-prefixed locator columns for composite identity.
          // Explicit internal references can request one; SQL wildcards are public schema only.
          if (isMinted(column)) continue;
          requested.get(source.table)?.add(column);
        }
      }
    }
  };
  for (const expression of expressions) collect(expression, false);
  for (const { expression } of plan.orderBy) collect(expression, true);
  for (const expression of expressions) assertWildcardSources(expression, sourceAliases);
  // Grouping is judged once every name resolved: an unknown name is reported as unknown
  // (PostgreSQL), not as an ungrouped column.
  validateGrouping(plan);
  return new Map([...requested].map(([table, columns]) => [table, [...columns]]));
}

/** A `t.*` argument (`count(t.*)`) names one of the block's sources (PostgreSQL's 42P01). */
function assertWildcardSources(expression: Expression, aliases: readonly string[]): void {
  for (const child of childExpressions(expression)) {
    if (child.kind === "wildcard" && child.table !== undefined && !aliases.includes(child.table))
      throw new TypeError(`missing FROM-clause entry for table "${child.table}"`);
    assertWildcardSources(child, aliases);
  }
}

/**
 * Before grouping is judged (lowering's path, prepareColumnarShape): every name the top-level
 * block reads resolves, else PostgreSQL's error for it — `missing FROM-clause entry for table
 * "z"` (42P01) for a qualifier no source has, `column "x" does not exist` (42703) for a name no
 * source has. A source whose columns are unknown here (a derived table) is assumed to have the
 * name; a bare name may also be an output alias. The top-level block has no outer scope, so an
 * unknown qualifier is an error there.
 */
function assertTopLevelNamesResolve(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): void {
  const sources = [plan.base, ...plan.joins];
  const aliases = sources.map((source) => source.alias);
  const known = sources.map((source) => {
    if (source.columnAliases !== undefined) return source.columnAliases;
    const baseCols = sourceWildcardColumns(source, columnsOf);
    if (baseCols === undefined) return undefined;
    if (source.derived === undefined) return baseCols;
    const names = new Set(baseCols);
    for (const item of source.derived.select) {
      const label = rowOutputName(item) ?? rowOutputName(item.expression);
      if (label !== undefined) names.add(label);
    }
    return [...names];
  });
  const outputs = new Set(plan.select.map((item) => item.alias));
  // One accumulator in depth-first order: a per-level flatMap would copy every descendant's
  // references again at each ancestor, quadratic in the expression depth.
  const collectColumns = (
    expression: Expression,
    found: Array<Extract<Expression, { kind: "column" }>> = [],
  ): Array<Extract<Expression, { kind: "column" }>> => {
    if (expression.kind === "column") {
      if (!recordDeclaredTypes || rowFieldSource(expression) === undefined) found.push(expression);
    } else if (expression.kind !== "subquery" && expression.kind !== "exists") {
      for (const child of childExpressions(expression)) collectColumns(child, found);
    }
    return found;
  };
  const check = (expression: Expression, allowOutputAliases: boolean): void => {
    for (const col of collectColumns(expression)) {
      const parts = columnExprParts(col);
      if (parts === undefined || isMinted(parts.column)) continue;
      if (parts.qualifier !== undefined) {
        if (isMinted(parts.qualifier)) continue;
        const position = aliases.indexOf(parts.qualifier);
        if (position === -1)
          throw new TypeError(`missing FROM-clause entry for table "${parts.qualifier}"`);
        const columns = known[position];
        if (columns !== undefined && !columns.includes(parts.column))
          throw new TypeError(`column ${parts.qualifier}.${parts.column} does not exist`);
      } else if (
        (!allowOutputAliases || !outputs.has(parts.column)) &&
        !aliases.includes(parts.column) &&
        known.every((columns) => columns !== undefined && !columns.includes(parts.column))
      ) {
        throw new TypeError(`column "${parts.column}" does not exist`);
      }
    }
    assertWildcardSources(expression, aliases);
  };
  for (const expression of plan.groupBy) check(expression, true);
  for (const predicate of plan.having) {
    check(predicate.left, true);
    check(predicate.right, true);
  }
  for (const item of plan.select)
    if (item.expression.kind !== "wildcard") check(item.expression, false);
}

/**
 * Derives a schema-less table's searchable document columns for MATCH(*) expansion: every
 * column that ever held a non-boolean value. Boolean-only and all-null columns contribute
 * nothing to a document either way, so excluding them preserves match semantics exactly.
 */
/** Every column a row table's rows ever mention, in first-seen order, for wildcard expansion. */
function wildcardRowColumns(
  tables: ReadonlyMap<string, DatabaseRow[]>,
): (tableName: string) => readonly string[] | undefined {
  return (tableName) => {
    const rows = tables.get(tableName);
    if (rows === undefined) return undefined;
    const names: string[] = [];
    const seen = new Set<string>();
    for (const row of rows) {
      for (const name of Object.keys(row)) {
        if (seen.has(name)) continue;
        seen.add(name);
        names.push(name);
      }
    }
    return names;
  };
}

function rowTableSearchableColumns(
  tables: ReadonlyMap<string, DatabaseRow[]>,
): (tableName: string) => readonly string[] | undefined {
  return (tableName) => {
    const rows = tables.get(tableName);
    if (rows === undefined) return undefined;
    const searchable = new Set<string>();
    const booleans = new Set<string>();
    for (const row of rows) {
      for (const [name, value] of Object.entries(row)) {
        if (typeof value === "boolean") booleans.add(name);
        else if (value !== null) searchable.add(name);
      }
    }
    return [...searchable].filter((name) => !booleans.has(name));
  };
}

/** LIMIT/OFFSET placeholders never reach an executor: unresolved ones would silently no-op. */
function assertTailParametersBound(plan: CompiledQuery): void {
  const check = (block: CompiledQuery): void => {
    if (block.limitParameter !== undefined || block.offsetParameter !== undefined) {
      throw new TypeError("LIMIT/OFFSET placeholders are unbound; pass parameters when executing");
    }
    forEachNestedBlock(block, check);
  };
  check(plan);
}

/** Wraps a prepared query so every result passes through one more projection or trim. */
function trimPreparedResults(
  prepared: PreparedQuery,
  trim: (result: QueryResult) => QueryResult,
): PreparedQuery {
  return {
    sql: prepared.sql,
    tables: prepared.tables,
    get memoryUsage() {
      return prepared.memoryUsage;
    },
    execute: () => trim(prepared.execute()),
    executeAsync: async (options) => trim(await prepared.executeAsync(options)),
    executeBatches: (options, consume) =>
      prepared.executeBatches(options, (batch) => consume(trim(batch))),
    close: () => {
      prepared.close();
    },
  };
}

export function createPreparedQuery(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
  options: QueryExecutionOptions = {},
): PreparedQuery {
  assertTailParametersBound(plan);
  plan = resolveStatementDatetimes(plan);
  plan = bindPendingSelectShapes(plan, wildcardRowColumns(tables));
  plan = mergeJoinColumns(plan, wildcardRowColumns(tables));
  plan = unifyPlanGroupedReferences(plan, wildcardRowColumns(tables));
  validateGrouping(plan);
  // The schema-dependent rewrites run before derived sources materialize, because both can
  // turn a scanned table into one more derived block.
  plan = expandSourceColumnAliases(plan, wildcardRowColumns(tables));
  plan = expandNaturalJoins(plan, wildcardRowColumns(tables));
  plan = expandQualifiedWildcards(plan, wildcardRowColumns(tables));
  const ties = withTiesPlan(plan);
  if (ties.plan !== plan)
    return trimPreparedResults(createPreparedQuery(ties.plan, tables, options), ties.trim);
  // Rows passed to this low-level public entry point are public SQL values. Escape the private
  // string-domain namespace before derived blocks add their own already-internal results. This
  // comes after WITH TIES lowering because that lowering recursively prepares the same input.
  tables = cloneRowTables(tables, true);
  // Every engine entry expands MATCH(*) exactly once, here against the row tables' own
  // columns; past this point no executor sees the "*" sentinel.
  plan = expandFtsColumns(plan, rowTableSearchableColumns(tables));
  const memory = new QueryMemoryContext(options.executionMemoryBudgetBytes);
  try {
    // Scalar subqueries and derived row sources are materialized before the vector plan is
    // prepared. They must share the same context: otherwise a tiny (or the finite default)
    // budget would apply only after an arbitrarily large intermediate had already escaped the
    // memory model.
    const resolution = subqueryResolutionSteps(plan);
    for (const step of resolution.steps) {
      step.substitute(executeRowQueryInternal(step.block, tables, memory));
    }
    plan = resolution.plan;
    tables = resolveDerivedRowTables(plan, tables, memory);
    plan = expandDistinctWildcard(plan, wildcardRowColumns(tables));
    if ([...tables.values()].some((rows) => rows.length === 0)) {
      if (options.executionMemoryBudgetBytes !== undefined) {
        throw new TypeError(
          "Query memory budgets require typed columnar schemas when an input table is empty",
        );
      }
      return createPreparedRowQuery(plan, tables, memory);
    }
    return trimPreparedResults(
      createPreparedColumnarQuery(plan, normalizeColumnarTables(plan, tables), memory),
      externalizeQueryResult,
    );
  } catch (error) {
    memory.close();
    throw error;
  }
}

/**
 * The shape passes `createPreparedColumnarQuery` runs before binding, in the same order, for the
 * 1.0 lowering, which binds against its own catalog: pending wildcard shapes, source
 * column aliases, NATURAL joins, qualified and DISTINCT wildcards, grouped references, then the
 * grouping check. WITH TIES and the statement clock stay in the plan (the IR has both).
 */
export function prepareColumnarShape(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  const diagnostic = needsTypeAnalysis(plan);
  plan = bindNativePendingSelectShapes(plan, columnsOf, undefined, columnTypeOf);
  plan = expandSourceColumnAliases(plan, columnsOf);
  plan = expandNaturalJoins(plan, columnsOf);
  if (!diagnostic) plan = expandQualifiedWildcards(plan, columnsOf);
  plan = expandDistinctWildcard(plan, columnsOf);
  plan = unifyPlanGroupedReferences(plan, columnsOf, columnTypeOf);
  if (!diagnostic) {
    if (!isNoFromSource(plan.base)) assertTopLevelNamesResolve(plan, columnsOf);
    validateGrouping(plan);
  }
  return plan;
}

/** Internal columnar entry point used after MinnowDatabase materializes a stable snapshot. */
export function createPreparedColumnarQuery(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, ColumnarTable>,
  memory: QueryMemoryContext = new QueryMemoryContext(),
  preparedOptions: {
    ftsStats?: ReadonlyMap<string, FtsStats>;
    /** False only when catalog-backed schema inference proves every output is already public. */
    outputNeedsExternalization?: boolean;
    /** Catalog-inferred logical domains, positionally aligned with the visible output. */
    outputColumnDomains?: ReadonlyArray<SqlDomain | null>;
  } = {},
): PreparedQuery {
  plan = resolveStatementDatetimes(plan);
  const columnarColumns = (tableName: string): readonly string[] | undefined => {
    const table = tables.get(tableName);
    return table === undefined
      ? undefined
      : [...table.columns.keys()].filter((name) => !isMinted(name));
  };
  plan = bindPendingSelectShapes(plan, columnarColumns);
  const ties = withTiesPlan(plan);
  if (ties.plan !== plan) {
    return trimPreparedResults(
      createPreparedColumnarQuery(ties.plan, tables, memory, preparedOptions),
      ties.trim,
    );
  }
  plan = expandSourceColumnAliases(plan, columnarColumns);
  plan = expandNaturalJoins(plan, columnarColumns);
  plan = expandQualifiedWildcards(plan, columnarColumns);
  plan = expandDistinctWildcard(plan, columnarColumns);
  plan = unifyPlanGroupedReferences(plan, columnarColumns);
  validateGrouping(plan);
  let closed = false;
  let prepared: PreparedVectorQuery | undefined;
  try {
    prepared = prepareVectorQuery(plan, tables, {
      memoryContext: memory,
      ...(preparedOptions.ftsStats === undefined ? {} : { ftsStats: preparedOptions.ftsStats }),
    });
  } catch (error) {
    memory.close();
    throw error;
  }
  const outputNeedsExternalization = preparedOptions.outputNeedsExternalization;
  let outputColumnDomains = preparedOptions.outputColumnDomains;
  if (outputColumnDomains === undefined) {
    try {
      const schemas = new Map<string, SqlColumnSchema[]>(
        [...tables].map(([name, table]) => [
          name,
          [...table.columns].map(([columnName, vector]) => ({
            name: columnName,
            type: vector.kind,
          })),
        ]),
      );
      outputColumnDomains = inferResultColumnDomains(plan, schemas);
    } catch {
      // This low-level schema-less entry point may not have enough source information. Known
      // expression domains (including JSON constructors) are still inferred whenever it does.
      outputColumnDomains = undefined;
    }
  }
  return {
    sql: plan.sql,
    tables: [plan.base.table, ...plan.joins.map((join) => join.table)],
    get memoryUsage() {
      return memory.usage;
    },
    execute() {
      if (closed || prepared === undefined) throw new Error("Prepared query is closed");
      return markExternalizationState(
        withColumnDomains(prepared.execute(), outputColumnDomains),
        outputNeedsExternalization,
      );
    },
    async executeAsync(options) {
      if (closed || prepared === undefined) throw new Error("Prepared query is closed");
      return markExternalizationState(
        withColumnDomains(await prepared.executeAsync(options), outputColumnDomains),
        outputNeedsExternalization,
      );
    },
    executeBatches(options, consume) {
      if (closed || prepared === undefined) throw new Error("Prepared query is closed");
      return prepared.executeBatches(options, (batch) =>
        consume(
          markExternalizationState(
            withColumnDomains(batch, outputColumnDomains),
            outputNeedsExternalization,
          ),
        ),
      );
    },
    close() {
      if (closed) return;
      closed = true;
      prepared?.close();
      prepared = undefined;
      memory.close();
    },
  };
}

function createPreparedRowQuery(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
  memory: QueryMemoryContext,
): PreparedQuery {
  let closed = false;
  let rows: ReadonlyMap<string, DatabaseRow[]> | undefined = cloneRowTables(tables);
  return {
    sql: plan.sql,
    tables: [plan.base.table, ...plan.joins.map((join) => join.table)],
    get memoryUsage() {
      return memory.usage;
    },
    execute() {
      if (closed || rows === undefined) throw new Error("Prepared query is closed");
      const executionMemory = memory.createChild();
      try {
        return externalizeQueryResult(
          executeRowQueryInternal(plan, cloneRowTables(rows), executionMemory),
        );
      } finally {
        executionMemory.close();
      }
    },
    async executeAsync() {
      if (closed || rows === undefined) throw new Error("Prepared query is closed");
      const executionMemory = memory.createChild();
      try {
        return externalizeQueryResult(
          executeRowQueryInternal(plan, cloneRowTables(rows), executionMemory),
        );
      } finally {
        executionMemory.close();
      }
    },
    async executeBatches(options, consume) {
      if (closed || rows === undefined) throw new Error("Prepared query is closed");
      if (!Number.isSafeInteger(options.batchRows) || options.batchRows <= 0) {
        throw new RangeError("Query batch rows must be a positive whole number");
      }
      const executionMemory = memory.createChild();
      let result: QueryResult;
      try {
        result = externalizeQueryResult(
          executeRowQueryInternal(plan, cloneRowTables(rows), executionMemory),
        );
      } finally {
        executionMemory.close();
      }
      for (let start = 0; start < result.rows.length; start += options.batchRows) {
        options.signal?.throwIfAborted();
        await consume({
          columns: [...result.columns],
          columnDomains: [...result.columnDomains],
          rows: result.rows.slice(start, start + options.batchRows),
        });
      }
      return result.columns;
    },
    close() {
      closed = true;
      rows = undefined;
      memory.close();
    },
  };
}

// protectText defaults OFF here — the row engine's own tables are already inside the SQL
// boundary — but ON in vector.ts's columnarTableFromRows, which ingests caller-owned rows.
// A new call site must pick deliberately, not inherit whichever default is nearest.
function cloneRowTables(
  tables: ReadonlyMap<string, DatabaseRow[]>,
  protectText = false,
): ReadonlyMap<string, DatabaseRow[]> {
  return new Map(
    [...tables].map(([name, rows]) => [
      name,
      rows.map((row) =>
        Object.fromEntries(
          Object.entries(row).map(([column, value]) => [
            column,
            value instanceof Date
              ? copyDate(value)
              : protectText && typeof value === "string"
                ? protectedSqlTextValue(value)
                : value,
          ]),
        ),
      ),
    ]),
  );
}

export function executeQuery(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
  options: QueryExecutionOptions = {},
): QueryResult {
  const prepared = createPreparedQuery(plan, tables, options);
  try {
    return externalizeQueryResult(prepared.execute());
  } finally {
    prepared.close();
  }
}

/**
 * Combines set-operation member results positionally under the first member's column names,
 * folding left: UNION deduplicates the entire accumulated set, UNION ALL concatenates. Values
 * compare with SQL grouping semantics (NULLs equal, dates by instant, signed zeros equal).
 */
export function combineUnionResults(
  results: readonly QueryResult[],
  ops: readonly SetOperator[],
): QueryResult {
  const first = results[0];
  if (first === undefined) throw new TypeError("A UNION requires at least one member");
  const columns = first.columns;
  const renamed = results.map((result, index) => {
    if (result.columns.length !== columns.length) {
      throw new TypeError("UNION members must select the same number of columns");
    }
    if (index === 0) return result.rows;
    return result.rows.map((row) =>
      Object.fromEntries(
        columns.map((name, column) => [name, row[result.columns[column] ?? ""] ?? null]),
      ),
    );
  });
  const encode = (row: QueryRow): string =>
    JSON.stringify(
      columns.map((name) => {
        return encodeSqlEqualityValue(row[name] ?? null);
      }),
    );
  const dedupe = (rows: readonly QueryRow[]): QueryRow[] => {
    const seen = new Set<string>();
    const deduplicated: QueryRow[] = [];
    for (const row of rows) {
      const key = encode(row);
      if (seen.has(key)) continue;
      seen.add(key);
      deduplicated.push(row);
    }
    return deduplicated;
  };
  let combined = renamed[0] ?? [];
  for (let index = 1; index < renamed.length; index += 1) {
    const next = renamed[index] ?? [];
    const op = ops[index - 1] ?? "union";
    if (op === "union all") {
      combined = [...combined, ...next];
      continue;
    }
    if (op === "union") {
      combined = dedupe([...combined, ...next]);
      continue;
    }
    if (op === "intersect all" || op === "except all") {
      // Bag semantics: each right-side occurrence consumes at most one left-side occurrence.
      const counts = new Map<string, number>();
      for (const row of next) {
        const key = encode(row);
        counts.set(key, (counts.get(key) ?? 0) + 1);
      }
      combined = combined.filter((row) => {
        const key = encode(row);
        const remaining = counts.get(key) ?? 0;
        if (remaining > 0) counts.set(key, remaining - 1);
        return op === "intersect all" ? remaining > 0 : remaining === 0;
      });
      continue;
    }
    // INTERSECT and EXCEPT return distinct left-side rows filtered by right-side membership.
    const membership = new Set(next.map(encode));
    combined = dedupe(combined).filter((row) =>
      op === "intersect" ? membership.has(encode(row)) : !membership.has(encode(row)),
    );
  }
  return { columns: [...columns], columnDomains: [...first.columnDomains], rows: combined };
}

function encodeRowKey(columns: readonly string[]): (row: QueryRow) => string {
  return (row) =>
    JSON.stringify(
      columns.map((name) => {
        return encodeSqlEqualityValue(row[name] ?? null);
      }),
    );
}

interface RecursiveCteState {
  readonly columns: readonly string[];
  readonly rows: QueryRow[];
  frontier: QueryRow[];
  iterations: number;
  absorb(step: QueryResult): void;
}

/**
 * Drives one recursive CTE to its fixpoint: absorb() renames a step result positionally onto the
 * base columns, appends what is new (all rows for UNION ALL, unseen rows for UNION), and refreshes
 * the frontier. Hard caps bound runaway recursions explicitly instead of exhausting memory.
 */
export function createRecursiveCteState(base: QueryResult, all: boolean): RecursiveCteState {
  const columns = base.columns;
  const encode = encodeRowKey(columns);
  const seen = new Set<string>();
  const admit = (candidates: readonly QueryRow[]): QueryRow[] => {
    if (all) return [...candidates];
    const fresh: QueryRow[] = [];
    for (const row of candidates) {
      const key = encode(row);
      if (seen.has(key)) continue;
      seen.add(key);
      fresh.push(row);
    }
    return fresh;
  };
  const state: RecursiveCteState = {
    columns,
    rows: [],
    frontier: [],
    iterations: 0,
    absorb(step: QueryResult): void {
      state.iterations += 1;
      if (state.iterations > MAX_RECURSIVE_ITERATIONS) {
        throw new RangeError(
          `Recursive CTE exceeded ${String(MAX_RECURSIVE_ITERATIONS)} iterations`,
        );
      }
      if (step.columns.length !== columns.length) {
        throw new TypeError("Recursive CTE members must select the same number of columns");
      }
      const renamed = step.rows.map((row) =>
        Object.fromEntries(
          columns.map((name, column) => [name, row[step.columns[column] ?? ""] ?? null]),
        ),
      );
      state.frontier = admit(renamed);
      state.rows.push(...state.frontier);
      if (state.rows.length > MAX_RECURSIVE_ROWS) {
        throw new RangeError(`Recursive CTE exceeded ${String(MAX_RECURSIVE_ROWS)} rows`);
      }
    },
  };
  const seeded = admit(base.rows);
  state.rows.push(...seeded);
  state.frontier = seeded;
  return state;
}

/** The direct child expressions of a node; subqueries and EXISTS scope their own blocks. */
export function childExpressions(expression: Expression): Expression[] {
  const out: Expression[] = [];
  someChildExpression(expression, (child) => {
    out.push(child);
    return false;
  });
  return out;
}

/* eslint-disable @typescript-eslint/prefer-for-of -- Hot AST walkers: indexed loops avoid V8 Ignition ArrayIterator allocations (native-preparation-scaling.test.ts). */
function walkChildExpressions(
  expression: Expression,
  fn: (child: Expression) => unknown,
  shortCircuit: boolean,
): boolean {
  switch (expression.kind) {
    case "binary":
    case "condition":
    case "logical":
      if (fn(expression.left) === true && shortCircuit) return true;
      return fn(expression.right) === true && shortCircuit;
    case "call": {
      const args = expression.arguments;
      for (let i = 0; i < args.length; i++) {
        const arg = args[i];
        if (arg !== undefined && fn(arg) === true && shortCircuit) return true;
      }
      const orderBy = expression.aggregateOrderBy;
      if (orderBy !== undefined) {
        for (let i = 0; i < orderBy.length; i++) {
          const order = orderBy[i];
          if (order !== undefined && fn(order.expression) === true && shortCircuit) return true;
        }
      }
      return false;
    }
    case "list": {
      const items = expression.items;
      for (let i = 0; i < items.length; i++) {
        const item = items[i];
        if (item !== undefined && fn(item) === true && shortCircuit) return true;
      }
      return false;
    }
    case "not":
      return fn(expression.operand) === true && shortCircuit;
    case "case": {
      const branches = expression.branches;
      for (let i = 0; i < branches.length; i++) {
        const branch = branches[i];
        if (branch !== undefined) {
          if (fn(branch.when) === true && shortCircuit) return true;
          if (fn(branch.then) === true && shortCircuit) return true;
        }
      }
      return (
        expression.otherwise !== undefined && fn(expression.otherwise) === true && shortCircuit
      );
    }
    case "fts": {
      const cols = expression.columns;
      if (cols !== "*") {
        for (let i = 0; i < cols.length; i++) {
          const col = cols[i];
          if (col !== undefined && fn(col) === true && shortCircuit) return true;
        }
      }
      return false;
    }
    case "window": {
      const inputs = windowInputsOf(expression);
      const part = expression.partitionBy;
      for (let i = 0; i < part.length; i++) {
        const p = part[i];
        if (p !== undefined && fn(p) === true && shortCircuit) return true;
      }
      const orderBy = expression.orderBy;
      for (let i = 0; i < orderBy.length; i++) {
        const order = orderBy[i];
        if (order !== undefined && fn(order.expression) === true && shortCircuit) return true;
      }
      if (expression.argument !== undefined && fn(expression.argument) === true && shortCircuit)
        return true;
      if (
        inputs.offsetExpression !== undefined &&
        fn(inputs.offsetExpression) === true &&
        shortCircuit
      )
        return true;
      if (
        inputs.fallbackExpression !== undefined &&
        fn(inputs.fallbackExpression) === true &&
        shortCircuit
      )
        return true;
      return false;
    }
    default:
      return false;
  }
}

/** Zero-allocation traversal over an expression's direct children (same set as `childExpressions`). */
export function forEachChildExpression(
  expression: Expression,
  visit: (child: Expression) => void,
): void {
  walkChildExpressions(expression, visit, false);
}

/** Zero-allocation short-circuiting predicate over an expression's direct children. */
export function someChildExpression(
  expression: Expression,
  test: (child: Expression) => boolean,
): boolean {
  return walkChildExpressions(expression, test, true);
}

/**
 * `childExpressions` in reverse: the same node with each child replaced by `map(child)`. A node
 * with no children — or one whose children are positions this cannot rebuild, like a window's
 * own clauses — comes back untouched, so a caller that rewrites a subtree has to reach those
 * itself. Kept beside `childExpressions` because the two have to agree about what a child is.
 */
export function mapChildExpressions(
  expression: Expression,
  map: (child: Expression) => Expression,
): Expression {
  if (expression.kind === "binary" || expression.kind === "condition") {
    return { ...expression, left: map(expression.left), right: map(expression.right) };
  }
  if (expression.kind === "logical") {
    return { ...expression, left: map(expression.left), right: map(expression.right) };
  }
  if (expression.kind === "not") return { ...expression, operand: map(expression.operand) };
  if (expression.kind === "call") {
    const mapped: Expression = {
      ...expression,
      arguments: expression.arguments.map(map),
      ...(expression.aggregateOrderBy === undefined
        ? {}
        : {
            aggregateOrderBy: expression.aggregateOrderBy.map((order) => ({
              ...order,
              expression: map(order.expression),
            })),
          }),
    };
    copyJsonCall(expression, mapped);
    copyDatePart(expression, mapped);
    return mapped;
  }
  if (expression.kind === "list") {
    const mapped: Expression = { ...expression, items: expression.items.map(map) };
    copyJsonCall(expression, mapped);
    return mapped;
  }
  if (expression.kind === "case") {
    const mapped: Expression = {
      ...expression,
      branches: expression.branches.map((branch) => ({
        when: map(branch.when),
        then: map(branch.then),
      })),
      ...(expression.otherwise === undefined ? {} : { otherwise: map(expression.otherwise) }),
    };
    copyJsonCall(expression, mapped);
    return mapped;
  }
  return expression;
}

/**
 * Visits every expression position of one block — select, predicates, HAVING, GROUP BY,
 * ORDER BY, and join conditions — without descending into nested blocks. Every plan feature
 * that scans "all expressions of a block" goes through here, so a future clause is added to
 * one list instead of one per feature.
 */
export function forEachBlockExpression(
  block: CompiledQuery,
  visit: (expression: Expression) => void,
): void {
  const select = block.select;
  for (let i = 0; i < select.length; i++) {
    const item = select[i];
    if (item !== undefined) visit(item.expression);
  }
  const predicates = block.predicates;
  for (let i = 0; i < predicates.length; i++) {
    const predicate = predicates[i];
    if (predicate !== undefined) {
      visit(predicate.left);
      visit(predicate.right);
    }
  }
  const having = block.having;
  for (let i = 0; i < having.length; i++) {
    const predicate = having[i];
    if (predicate !== undefined) {
      visit(predicate.left);
      visit(predicate.right);
    }
  }
  const groupBy = block.groupBy;
  for (let i = 0; i < groupBy.length; i++) {
    const group = groupBy[i];
    if (group !== undefined) visit(group);
  }
  const orderBy = block.orderBy;
  for (let i = 0; i < orderBy.length; i++) {
    const order = orderBy[i];
    if (order !== undefined) visit(order.expression);
  }
  const joins = block.joins;
  for (let i = 0; i < joins.length; i++) {
    const join = joins[i];
    if (join !== undefined) {
      visit(join.left);
      visit(join.right);
      if (join.on !== undefined) visit(join.on);
    }
  }
}

function visitNestedSourceBlocks(
  source: TableSource,
  visit: (nested: CompiledQuery) => void,
): void {
  if (source.derived !== undefined) visit(source.derived);
  if (source.union !== undefined) {
    const blocks = source.union.blocks;
    for (let i = 0; i < blocks.length; i++) {
      const member = blocks[i];
      if (member !== undefined) visit(member);
    }
  }
  if (source.windowed !== undefined) visit(source.windowed.block);
  if (source.recursive !== undefined) {
    visit(source.recursive.base);
    visit(source.recursive.step);
  }
}

/** Visits every nested block of one block's sources (derived, union, windowed, recursive). */
export function forEachNestedBlock(
  block: CompiledQuery,
  visit: (nested: CompiledQuery) => void,
): void {
  visitNestedSourceBlocks(block.base, visit);
  const joins = block.joins;
  for (let i = 0; i < joins.length; i++) {
    const join = joins[i];
    if (join !== undefined) visitNestedSourceBlocks(join, visit);
  }
}
/* eslint-enable @typescript-eslint/prefer-for-of */

/** Whether any nested block of one block's sources passes `test`, in visiting order. */
function someNestedBlock(block: CompiledQuery, test: (nested: CompiledQuery) => boolean): boolean {
  let found = false;
  forEachNestedBlock(block, (nested) => {
    if (!found) found = test(nested);
  });
  return found;
}

/**
 * Whether an expression is integer-typed the way PostgreSQL types it: an INTEGER, BIGINT, or
 * SMALLINT column, an integer constant, COUNT, an integer CAST, SUM/MIN/MAX/ABS over an
 * integer, MOD over integers, a CASE/COALESCE/NULLIF/GREATEST/LEAST whose every branch is an
 * integer, or `+ - * / %` over two integers. A bound parameter takes the type of its integer
 * partner, as PostgreSQL infers `qty / $1`. `date - date` is the integer count of days between
 * them, so `(shipped - placed) / 7` truncates too; `columnDatetime` and `tableDatetimes` say which
 * columns are DATE. A column the caller cannot type is not an integer, so the compiler's static
 * answer only ever widens once the catalog is known.
 */
/**
 * Per-pass memo for `integerTypedExpression` and `datetimeTypeKind` while
 * `annotateIntegerDivision` runs. That pass types every node bottom-up; without the memo each
 * node re-types its whole subtree, which is quadratic in an operator chain. Keyed by the column resolver, so a subquery block's own scope
 * never shares answers with its parent. Cleared when the outermost pass returns.
 */
let typingMemo: WeakMap<object, WeakMap<Expression, unknown>> | null = null;

/** One answer of `compute` per expression and resolver while the pass memo is active (integer
 * typing, and `datetimeTypeKind`, which every subtraction asks of both operands). */
function memoizedType<T>(resolver: object, expression: Expression, compute: () => T): T {
  if (typingMemo === null) return compute();
  let memo = typingMemo.get(resolver);
  if (memo === undefined) typingMemo.set(resolver, (memo = new WeakMap()));
  if (memo.has(expression)) return memo.get(expression) as T;
  const answer = compute();
  memo.set(expression, answer);
  return answer;
}

export function integerTypedExpression(
  expression: Expression,
  columnInteger: (reference: string) => boolean = () => false,
  tableIntegerColumns?: (table: string) => IntegerColumns | undefined,
  columnDatetime: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tableDatetimes?: (table: string) => DatetimeColumns | undefined,
): boolean {
  return memoizedType(columnInteger, expression, () =>
    integerTypedExpressionOnce(
      expression,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    ),
  );
}

function integerTypedExpressionOnce(
  expression: Expression,
  columnInteger: (reference: string) => boolean,
  tableIntegerColumns?: (table: string) => IntegerColumns | undefined,
  columnDatetime: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tableDatetimes?: (table: string) => DatetimeColumns | undefined,
): boolean {
  const typed = (candidate: Expression): boolean =>
    integerTypedExpression(
      candidate,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    );
  // PostgreSQL resolves CASE branches and COALESCE-style arguments to one common type, and a
  // NULL or a placeholder has none of its own: `CASE x WHEN 1 THEN NULL ELSE qty END` is an
  // integer. At least one value must carry the integer type.
  const unifiesToInteger = (values: readonly Expression[]): boolean => {
    let integer = false;
    for (const value of values) {
      if (value.kind === "parameter" || (value.kind === "literal" && value.value === null)) {
        continue;
      }
      if (!typed(value)) return false;
      integer = true;
    }
    return integer;
  };
  switch (expression.kind) {
    case "subquery": {
      // A scalar subquery has the type of its one output, read in the inner block's scope. An
      // outer (correlated) column is opaque there and reads as not-an-integer.
      const item = expression.block.select[0];
      return (
        expression.block.select.length === 1 &&
        item !== undefined &&
        integerTypedExpression(
          item.expression,
          blockColumnIntegerResolver(expression.block, tableIntegerColumns, tableDatetimes),
          tableIntegerColumns,
          blockColumnDatetimeResolver(expression.block, tableDatetimes),
          tableDatetimes,
        )
      );
    }
    case "literal":
      return (
        typeof expression.value === "number" &&
        expression.exactText === undefined &&
        expression.decimal !== true &&
        expression.internalSqlValue !== true &&
        Number.isSafeInteger(expression.value)
      );
    case "column":
      return columnInteger(expression.reference);
    case "binary": {
      if (expression.operator === "||") return false;
      if (
        expression.operator === "-" &&
        dateDifference(expression, columnDatetime, tableDatetimes)
      ) {
        return true;
      }
      const left = typed(expression.left);
      const right = typed(expression.right);
      if (left && right) return true;
      return (
        (left && untypedOperand(expression.right)) || (right && untypedOperand(expression.left))
      );
    }
    case "call": {
      const { name, arguments: args } = expression;
      if (name === "COUNT") return true;
      if (name === "CAST") {
        return args[1]?.kind === "literal" && args[1].value === "number-integer";
      }
      if (name === "SUM" || name === "MIN" || name === "MAX" || name === "ABS") {
        return args.length === 1 && args[0] !== undefined && typed(args[0]);
      }
      if (name === "PERCENTILE_DISC" || name === "MODE") {
        return args[0] !== undefined && typed(args[0]);
      }
      if (integerResultFunctionNames.has(name)) return true;
      if (name === "MOD" || name === "GCD" || name === "LCM") {
        return args.length === 2 && args.every(typed);
      }
      if (name === "COALESCE" || name === "NULLIF" || name === "GREATEST" || name === "LEAST") {
        return unifiesToInteger(args);
      }
      return false;
    }
    case "case":
      return unifiesToInteger([
        ...expression.branches.map((branch) => branch.then),
        ...(expression.otherwise === undefined ? [] : [expression.otherwise]),
      ]);
    default:
      return false;
  }
}

/**
 * A placeholder or an untyped string constant: it takes its partner's type, as PostgreSQL
 * infers `qty / $1`, `'7' / 2`, and `placed - '2026-01-01'`.
 */
function untypedOperand(candidate: Expression): boolean {
  return (
    candidate.kind === "parameter" ||
    (candidate.kind === "literal" &&
      typeof candidate.value === "string" &&
      candidate.internalSqlValue !== true)
  );
}

/**
 * Whether `left - right` is PostgreSQL's `date - date`, the integer number of days between
 * two dates: both sides DATE, or one DATE beside an untyped constant or placeholder.
 */
function dateDifference(
  expression: Extract<Expression, { kind: "binary" }>,
  columnDatetime: (reference: string) => DatetimeTypeKind | undefined,
  tableDatetimes: ((table: string) => DatetimeColumns | undefined) | undefined,
): boolean {
  const left = datetimeTypeKind(expression.left, columnDatetime, tableDatetimes) === "date";
  const right = datetimeTypeKind(expression.right, columnDatetime, tableDatetimes) === "date";
  return (
    (left && (right || untypedOperand(expression.right))) ||
    (right && untypedOperand(expression.left))
  );
}

/**
 * Functions PostgreSQL declares as returning an integer-family type, including sequence BIGINTs:
 * `LENGTH(name) / 2` truncates there and in SQLite. INSTR is POSITION's compiled form.
 */
const integerResultFunctionNames: ReadonlySet<string> = new Set([
  "LENGTH",
  "OCTET_LENGTH",
  "INSTR",
  "STRPOS",
  "ASCII",
  "NUM_NULLS",
  "NUM_NONNULLS",
  "WIDTH_BUCKET",
  "NEXTVAL",
  "CURRVAL",
]);

/**
 * Whether a window column is integer-typed, PostgreSQL's way: the ranking functions and COUNT
 * always are, and SUM, MIN, MAX and the value functions are when their argument is.
 */
function windowIntegerTyped(window: WindowSpec, inputIntegers: ReadonlySet<string>): boolean {
  switch (window.name) {
    case "ROW_NUMBER":
    case "RANK":
    case "DENSE_RANK":
    case "NTILE":
    case "COUNT":
      return true;
    case "SUM":
    case "MIN":
    case "MAX":
    case "LAG":
    case "LEAD":
    case "FIRST_VALUE":
    case "LAST_VALUE":
    case "NTH_VALUE":
      return (
        window.argumentAlias !== undefined &&
        inputIntegers.has(window.argumentAlias) &&
        (typeof window.fallback !== "number" || Number.isSafeInteger(window.fallback))
      );
    default:
      return false;
  }
}

/** A table's integer columns, or `true` when every column may be one (the bind-time probe). */
export type IntegerColumns = ReadonlySet<string> | true;

/** PostgreSQL's integer `/`: truncation toward zero, NULL for a zero divisor. */
export function integerQuotient(left: number, right: number): number | null {
  if (right === 0) return null;
  if (!Number.isInteger(left) || !Number.isInteger(right)) return left / right;
  const quotient = Math.trunc(left / right);
  return quotient === 0 ? 0 : quotient;
}

/**
 * Marks arithmetic whose operands are integers, subquery blocks included, so every evaluator
 * checks the result range and truncates division the way PostgreSQL does. The historical name
 * is retained for callers that bind plans. Children are marked first: the
 * parent's typing reads the children, and `(a / b) / c` is integer only once `a / b` is.
 */
export function annotateIntegerDivision(
  expression: Expression,
  columnInteger: (reference: string) => boolean = () => false,
  tableIntegerColumns?: (table: string) => IntegerColumns | undefined,
  columnDatetime: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tableDatetimes?: (table: string) => DatetimeColumns | undefined,
): void {
  if (typingMemo !== null)
    return annotateIntegerDivisionOnce(
      expression,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    );
  typingMemo = new WeakMap();
  try {
    annotateIntegerDivisionOnce(
      expression,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    );
  } finally {
    typingMemo = null;
  }
}

function annotateIntegerDivisionOnce(
  expression: Expression,
  columnInteger: (reference: string) => boolean,
  tableIntegerColumns?: (table: string) => IntegerColumns | undefined,
  columnDatetime: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tableDatetimes?: (table: string) => DatetimeColumns | undefined,
): void {
  if (expression.kind === "subquery" || expression.kind === "exists") {
    annotatePlanIntegerDivision(expression.block, tableIntegerColumns, tableDatetimes);
    return;
  }
  for (const child of childExpressions(expression)) {
    annotateIntegerDivision(
      child,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    );
  }
  if (expression.kind === "call" && (expression.name === "SUM" || expression.name === "AVG")) {
    const argument = expression.arguments[0];
    if (
      argument !== undefined &&
      integerTypedExpression(
        argument,
        columnInteger,
        tableIntegerColumns,
        columnDatetime,
        tableDatetimes,
      )
    )
      expression.integerArgument = true;
  }
  if (
    expression.kind === "binary" &&
    expression.operator !== "||" &&
    expression.integer !== true &&
    integerTypedExpression(
      expression,
      columnInteger,
      tableIntegerColumns,
      columnDatetime,
      tableDatetimes,
    )
  ) {
    expression.integer = true;
  }
}

/**
 * The integer-typed output names of a block, for a derived source that reads it. Wildcards
 * expand to the integer columns of the sources they cover; a positional column-alias list
 * renames outputs in order.
 */
function blockIntegerOutputs(
  block: CompiledQuery,
  tableIntegerColumns: ((table: string) => IntegerColumns | undefined) | undefined,
  columnAliases: readonly string[] | undefined,
  tableDatetimes: ((table: string) => DatetimeColumns | undefined) | undefined,
): IntegerColumns {
  const resolver = blockColumnIntegerResolver(block, tableIntegerColumns, tableDatetimes);
  const datetimeResolver = blockColumnDatetimeResolver(block, tableDatetimes);
  const names: string[] = [];
  for (const item of block.select) {
    if (item.expression.kind === "wildcard") {
      const table = item.expression.table;
      for (const source of [block.base, ...block.joins]) {
        if (table !== undefined && source.alias !== table) continue;
        const columns = sourceIntegerColumns(source, tableIntegerColumns, tableDatetimes);
        if (columns === true) return true;
        for (const name of columns) if (resolver(name)) names.push(name);
      }
      continue;
    }
    if (
      integerTypedExpression(
        item.expression,
        resolver,
        tableIntegerColumns,
        datetimeResolver,
        tableDatetimes,
      )
    ) {
      names.push(item.alias);
    }
  }
  if (columnAliases === undefined) return new Set(names);
  const aliased = new Set<string>();
  block.select.forEach((item, index) => {
    const alias = columnAliases[index];
    if (alias !== undefined && item.expression.kind !== "wildcard" && names.includes(item.alias)) {
      aliased.add(alias);
    }
  });
  return aliased;
}

function sourceIntegerColumns(
  source: TableSource,
  tableIntegerColumns: ((table: string) => IntegerColumns | undefined) | undefined,
  tableDatetimes: ((table: string) => DatetimeColumns | undefined) | undefined,
): IntegerColumns {
  if (source.derived !== undefined) {
    return blockIntegerOutputs(
      source.derived,
      tableIntegerColumns,
      source.columnAliases,
      tableDatetimes,
    );
  }
  if (source.union !== undefined) {
    const first = source.union.blocks[0];
    return first === undefined
      ? new Set()
      : blockIntegerOutputs(first, tableIntegerColumns, source.columnAliases, tableDatetimes);
  }
  if (source.windowed !== undefined) {
    const inputs = blockIntegerOutputs(
      source.windowed.block,
      tableIntegerColumns,
      source.columnAliases,
      tableDatetimes,
    );
    if (inputs === true || source.columnAliases !== undefined) return inputs;
    const outputs = new Set(inputs);
    for (const window of source.windowed.windows) {
      if (windowIntegerTyped(window, inputs)) outputs.add(window.alias);
    }
    return outputs;
  }
  if (source.recursive !== undefined) {
    // A recursive CTE's columns take their types from its non-recursive term.
    return blockIntegerOutputs(
      source.recursive.base,
      tableIntegerColumns,
      source.columnAliases,
      tableDatetimes,
    );
  }
  return tableIntegerColumns?.(source.table) ?? new Set();
}

/** Resolves a column reference of one block to whether it names an integer column. */
function blockColumnIntegerResolver(
  block: CompiledQuery,
  tableIntegerColumns: ((table: string) => IntegerColumns | undefined) | undefined,
  tableDatetimes: ((table: string) => DatetimeColumns | undefined) | undefined,
): (reference: string) => boolean {
  const sources = [block.base, ...block.joins];
  const cache = new Map<TableSource, IntegerColumns>();
  const has = (columns: IntegerColumns, name: string): boolean =>
    columns === true || columns.has(name);
  const columnsOf = (source: TableSource): IntegerColumns => {
    let columns = cache.get(source);
    if (columns === undefined) {
      columns = sourceIntegerColumns(source, tableIntegerColumns, tableDatetimes);
      cache.set(source, columns);
    }
    return columns;
  };
  return (reference) => {
    const separator = reference.indexOf(".");
    if (separator !== -1) {
      const alias = reference.slice(0, separator);
      const name = reference.slice(separator + 1);
      const source = sources.find((candidate) => candidate.alias === alias);
      return source !== undefined && has(columnsOf(source), name);
    }
    let found = 0;
    for (const source of sources) if (has(columnsOf(source), reference)) found += 1;
    return found === 1;
  };
}

/**
 * Marks integer arithmetic throughout a plan, nested blocks first. Without a catalog only
 * constants, COUNT, integer CASTs, and differences of DATE constants type as integers; with
 * one, INTEGER columns and differences of DATE columns do too, and a derived source's outputs
 * follow from its own select list.
 */
export function annotatePlanIntegerDivision(
  plan: CompiledQuery,
  tableIntegerColumns?: (table: string) => IntegerColumns | undefined,
  tableDatetimes?: (table: string) => DatetimeColumns | undefined,
): void {
  forEachNestedBlock(plan, (nested) =>
    annotatePlanIntegerDivision(nested, tableIntegerColumns, tableDatetimes),
  );
  for (const source of [plan.base, ...plan.joins]) {
    if (source.windowed === undefined) continue;
    const inputs = blockIntegerOutputs(
      source.windowed.block,
      tableIntegerColumns,
      undefined,
      tableDatetimes,
    );
    for (const window of source.windowed.windows) {
      if (
        (window.name === "SUM" || window.name === "AVG") &&
        window.argumentAlias !== undefined &&
        (inputs === true || inputs.has(window.argumentAlias))
      )
        window.integerArgument = true;
    }
  }
  const resolver = blockColumnIntegerResolver(plan, tableIntegerColumns, tableDatetimes);
  const datetimeResolver = blockColumnDatetimeResolver(plan, tableDatetimes);
  forEachBlockExpression(plan, (expression) =>
    annotateIntegerDivision(
      expression,
      resolver,
      tableIntegerColumns,
      datetimeResolver,
      tableDatetimes,
    ),
  );
}

/**
 * Whether catalog binding could still mark a division in this plan: a `/` not yet marked whose
 * operands would be integers if every column were one. Plans without such a node — the common
 * case — need no clone at bind time.
 */
export function planMayHaveIntegerDivision(plan: CompiledQuery): boolean {
  const state = { found: false };
  const optimistic = (): boolean => true;
  const everyColumn = (): IntegerColumns => true;
  // Every column might be a DATE too, which makes `day - DATE '2026-01-01'` a candidate.
  const optimisticDate = (): DatetimeTypeKind => "date";
  const everyColumnDate = (): DatetimeColumns => EVERY_COLUMN_DATE;
  const probe = (expression: Expression): void => {
    if (state.found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (planMayHaveIntegerDivision(expression.block)) state.found = true;
      return;
    }
    if (
      expression.kind === "binary" &&
      expression.operator !== "||" &&
      expression.integer !== true &&
      integerTypedExpression(expression, optimistic, everyColumn, optimisticDate, everyColumnDate)
    ) {
      state.found = true;
      return;
    }
    if (
      expression.kind === "call" &&
      (expression.name === "SUM" || expression.name === "AVG") &&
      expression.integerArgument !== true &&
      expression.arguments[0] !== undefined &&
      integerTypedExpression(
        expression.arguments[0],
        optimistic,
        everyColumn,
        optimisticDate,
        everyColumnDate,
      )
    ) {
      state.found = true;
      return;
    }
    childExpressions(expression).forEach(probe);
  };
  forEachNestedBlock(plan, (nested) => {
    if (!state.found && planMayHaveIntegerDivision(nested)) state.found = true;
  });
  for (const source of [plan.base, ...plan.joins]) {
    if (
      source.windowed?.windows.some(
        (window) =>
          (window.name === "SUM" || window.name === "AVG") && window.integerArgument !== true,
      )
    )
      state.found = true;
  }
  if (!state.found) forEachBlockExpression(plan, probe);
  return state.found;
}

// --- Datetime types: date arithmetic and timestamp text ---------------------------------------

/**
 * What PostgreSQL types a datetime-valued expression as, where that is known before it runs:
 * `date`, `interval`, or `local` — a `timestamp` without time zone (a TIMESTAMP literal, a cast
 * to TIMESTAMP, MAKE_TIMESTAMP, LOCALTIMESTAMP, a DATE or TIMESTAMP plus an interval). Every
 * other datetime, a stored column above all, is an instant: PostgreSQL's `timestamp with time
 * zone` in a UTC session. The difference shows only in text, where a zoned value ends in `+00`.
 */
export type DatetimeTypeKind = "date" | "interval" | "local";

/** A table's DATE and INTERVAL columns by name, from the catalog. */
export interface DatetimeColumns {
  get(name: string): DatetimeTypeKind | undefined;
}

const NO_DATETIME_COLUMNS: DatetimeColumns = { get: () => undefined };
/** The bind-time probe's assumption: any column might be a DATE. */
const EVERY_COLUMN_DATE: DatetimeColumns = { get: () => "date" };
/** The bind-time probe's other assumption: any column might be a TIMESTAMP column. */
const EVERY_COLUMN_LOCAL: DatetimeColumns = { get: () => "local" };

/** The value functions whose result has their argument's type. */
const datetimeValueFunctions: ReadonlySet<string> = new Set([
  "FIRST_VALUE",
  "LAST_VALUE",
  "NTH_VALUE",
  "LAG",
  "LEAD",
  "MIN",
  "MAX",
]);

/**
 * PostgreSQL's common type of two datetime kinds, as CASE, COALESCE, and UNION resolve it: the
 * same kind, or `timestamp` for a DATE beside a TIMESTAMP. Anything else is not one of these.
 */
function unifiedDatetimeKind(
  left: DatetimeTypeKind | undefined,
  right: DatetimeTypeKind | undefined,
): DatetimeTypeKind | undefined {
  if (left === right) return left;
  if ((left === "date" && right === "local") || (left === "local" && right === "date")) {
    return "local";
  }
  return undefined;
}

/**
 * The PostgreSQL datetime type of an expression, read without running it; undefined for
 * anything that is not a DATE, an INTERVAL, or a timestamp without time zone. `column` names
 * the DATE and INTERVAL columns in scope and `tables` the catalog's, for nested blocks.
 */
export function datetimeTypeKind(
  expression: Expression,
  column: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tables?: (table: string) => DatetimeColumns | undefined,
): DatetimeTypeKind | undefined {
  return memoizedType(column, expression, () => datetimeTypeKindOnce(expression, column, tables));
}

function datetimeTypeKindOnce(
  expression: Expression,
  column: (reference: string) => DatetimeTypeKind | undefined,
  tables?: (table: string) => DatetimeColumns | undefined,
): DatetimeTypeKind | undefined {
  const kind = (candidate: Expression): DatetimeTypeKind | undefined =>
    datetimeTypeKind(candidate, column, tables);
  // A NULL or a placeholder has no type of its own; at least one value must carry one.
  const unify = (values: readonly Expression[]): DatetimeTypeKind | undefined => {
    let resolved: DatetimeTypeKind | undefined;
    let typed = false;
    for (const value of values) {
      if (value.kind === "parameter" || (value.kind === "literal" && value.value === null)) {
        continue;
      }
      const next = kind(value);
      if (next === undefined) return undefined;
      resolved = typed ? unifiedDatetimeKind(resolved, next) : next;
      if (resolved === undefined) return undefined;
      typed = true;
    }
    return resolved;
  };
  switch (expression.kind) {
    case "literal": {
      if (expression.timestamp === true) return expression.zoned === true ? undefined : "local";
      const domain = expression.sqlDomain?.kind;
      if (domain === "date" || domain === "interval") return domain;
      if (expression.internalSqlValue === true) {
        if (isDateDomainValue(expression.value)) return "date";
        if (intervalDomainParts(expression.value) !== undefined) return "interval";
      }
      return undefined;
    }
    case "column":
      return column(expression.reference);
    case "subquery": {
      const item = expression.block.select[0];
      return expression.block.select.length === 1 &&
        item !== undefined &&
        item.expression.kind !== "wildcard"
        ? datetimeTypeKind(
            item.expression,
            blockColumnDatetimeResolver(expression.block, tables),
            tables,
          )
        : undefined;
    }
    case "binary": {
      const { operator } = expression;
      if (operator === "*" || operator === "/") {
        const left = kind(expression.left);
        return left === "interval" || (operator === "*" && kind(expression.right) === "interval")
          ? "interval"
          : undefined;
      }
      if (operator !== "+" && operator !== "-") return undefined;
      const left = kind(expression.left);
      // An untyped constant or placeholder beside a DATE reads as a DATE (`day - '2026-01-01'`).
      const untypedRight = untypedOperand(expression.right);
      const right = untypedRight ? undefined : kind(expression.right);
      if (operator === "-") {
        if (left === "date") {
          if (right === "date" || untypedRight) return undefined;
          return right === "interval" ? "local" : right === "local" ? "interval" : "date";
        }
        if (left === "local") {
          return right === "local" || right === "date" || untypedRight ? "interval" : "local";
        }
        return left === "interval" && right === "interval" ? "interval" : undefined;
      }
      if (left === "date" || right === "date") {
        const other = left === "date" ? right : left;
        if (other === "interval") return "local";
        if (other === "date" || other === "local") return undefined;
        return "date";
      }
      if (left === "local" || right === "local") return "local";
      return left === "interval" && right === "interval" ? "interval" : undefined;
    }
    case "call": {
      const { name, arguments: args } = expression;
      const first = args[0];
      switch (name) {
        case "CAST": {
          const target = args[1];
          if (target?.kind !== "literal") return undefined;
          if (target.value === "date") return "date";
          if (target.value === "interval") return "interval";
          return target.value === "datetime" && target.timestamp === true ? "local" : undefined;
        }
        case "MAKE_TIMESTAMP":
          return "local";
        case "CURRENT_DATE":
          return "date";
        case "DATE_TRUNC":
          // PostgreSQL truncates a DATE as a timestamp with time zone.
          return args[1] !== undefined && kind(args[1]) === "local" ? "local" : undefined;
        case "DATE_ADD": {
          const base = first === undefined ? undefined : kind(first);
          return base === "local" || base === "date" ? "local" : undefined;
        }
        case "NULLIF":
        case "MINNOW_SINGLE_VALUE":
          return first === undefined ? undefined : kind(first);
        case "COALESCE":
        case "GREATEST":
        case "LEAST":
        case "MIN":
        case "MAX":
        case "MODE":
        case "PERCENTILE_DISC":
          return unify(args);
        default:
          break;
      }
      const simple = simpleScalarFunctionMeta.get(name);
      if (simple?.returns === "date" || simple?.returns === "interval") return simple.returns;
      if (simple?.returns === "argument") return first === undefined ? undefined : kind(first);
      return undefined;
    }
    case "case":
      return unify([
        ...expression.branches.map((branch) => branch.then),
        ...(expression.otherwise === undefined ? [] : [expression.otherwise]),
      ]);
    case "window":
      return datetimeValueFunctions.has(expression.name) && expression.argument !== undefined
        ? kind(expression.argument)
        : undefined;
    default:
      return undefined;
  }
}

/**
 * The DATE, INTERVAL, and timestamp-without-time-zone outputs of a block, for a source that
 * reads it. A wildcard passes through the columns of the sources it covers; a positional
 * column-alias list renames the outputs before the first wildcard.
 */
function blockDatetimeOutputs(
  block: CompiledQuery,
  tables: ((table: string) => DatetimeColumns | undefined) | undefined,
  columnAliases?: readonly string[],
): DatetimeColumns {
  const resolver = blockColumnDatetimeResolver(block, tables);
  const named = new Map<string, DatetimeTypeKind>();
  const covered: TableSource[] = [];
  let positional = columnAliases !== undefined;
  block.select.forEach((item, index) => {
    if (item.expression.kind === "wildcard") {
      positional = false;
      const table = item.expression.table;
      for (const source of [block.base, ...block.joins]) {
        if (table === undefined || source.alias === table) covered.push(source);
      }
      return;
    }
    const kind = datetimeTypeKind(item.expression, resolver, tables);
    if (kind === undefined) return;
    if (columnAliases === undefined) named.set(item.alias, kind);
    else if (positional && columnAliases[index] !== undefined) {
      named.set(columnAliases[index], kind);
    }
  });
  if (covered.length === 0 || columnAliases !== undefined) return named;
  const sources = covered.map((source) => sourceDatetimeColumns(source, tables));
  return {
    get: (name) => {
      const explicit = named.get(name);
      if (explicit !== undefined) return explicit;
      for (const source of sources) {
        const kind = source.get(name);
        if (kind !== undefined) return kind;
      }
      return undefined;
    },
  };
}

function sourceDatetimeColumns(
  source: TableSource,
  tables: ((table: string) => DatetimeColumns | undefined) | undefined,
): DatetimeColumns {
  if (source.derived !== undefined) {
    return blockDatetimeOutputs(source.derived, tables, source.columnAliases);
  }
  if (source.union !== undefined) {
    // A set operation's column has the members' common type: each member must agree.
    const [first, ...rest] = source.union.blocks;
    if (first === undefined) return NO_DATETIME_COLUMNS;
    const firstOutputs = blockDatetimeOutputs(first, tables);
    const names = source.columnAliases ?? first.select.map((item) => item.alias);
    const unified = new Map<string, DatetimeTypeKind>();
    first.select.forEach((item, index) => {
      const name = names[index];
      if (name === undefined || item.expression.kind === "wildcard") return;
      let kind = firstOutputs.get(item.alias);
      for (const member of rest) {
        const other = member.select[index];
        if (other === undefined || other.expression.kind === "wildcard") return;
        const otherKind = datetimeTypeKind(
          other.expression,
          blockColumnDatetimeResolver(member, tables),
          tables,
        );
        // An untyped NULL member takes the others' type.
        if (other.expression.kind === "literal" && other.expression.value === null) continue;
        kind = unifiedDatetimeKind(kind, otherKind);
      }
      if (kind !== undefined) unified.set(name, kind);
    });
    return unified;
  }
  if (source.windowed !== undefined) {
    const inputs = blockDatetimeOutputs(source.windowed.block, tables, source.columnAliases);
    if (source.columnAliases !== undefined) return inputs;
    const windows = new Map<string, DatetimeTypeKind>();
    for (const window of source.windowed.windows) {
      if (!datetimeValueFunctions.has(window.name) || window.argumentAlias === undefined) continue;
      const kind = inputs.get(window.argumentAlias);
      if (kind !== undefined) windows.set(window.alias, kind);
    }
    if (windows.size === 0) return inputs;
    return { get: (name) => windows.get(name) ?? inputs.get(name) };
  }
  if (source.recursive !== undefined) {
    // A recursive CTE's columns take their types from its non-recursive term.
    return blockDatetimeOutputs(source.recursive.base, tables, source.columnAliases);
  }
  return tables?.(source.table) ?? NO_DATETIME_COLUMNS;
}

/** Resolves a column reference of one block to its DATE, INTERVAL, or local-timestamp kind. */
function blockColumnDatetimeResolver(
  block: CompiledQuery,
  tables: ((table: string) => DatetimeColumns | undefined) | undefined,
): (reference: string) => DatetimeTypeKind | undefined {
  return sourcesDatetimeResolver([block.base, ...block.joins], tables);
}

/** `blockColumnDatetimeResolver` over a block's sources, before the block itself exists. */
function sourcesDatetimeResolver(
  sources: readonly TableSource[],
  tables: ((table: string) => DatetimeColumns | undefined) | undefined,
): (reference: string) => DatetimeTypeKind | undefined {
  const cache = new Map<TableSource, DatetimeColumns>();
  const columnsOf = (source: TableSource): DatetimeColumns => {
    let columns = cache.get(source);
    if (columns === undefined) {
      columns = sourceDatetimeColumns(source, tables);
      cache.set(source, columns);
    }
    return columns;
  };
  return (reference) => {
    const separator = reference.indexOf(".");
    if (separator !== -1) {
      const alias = reference.slice(0, separator);
      const source = sources.find((candidate) => candidate.alias === alias);
      return source === undefined
        ? undefined
        : columnsOf(source).get(reference.slice(separator + 1));
    }
    let found: DatetimeTypeKind | undefined;
    let count = 0;
    for (const source of sources) {
      const kind = columnsOf(source).get(reference);
      if (kind === undefined) continue;
      found = kind;
      count += 1;
    }
    return count === 1 ? found : undefined;
  };
}

/**
 * How a text or JSON rendering reads each argument of one call: "text" for PostgreSQL's text
 * output (CAST to text, CONCAT, FORMAT, QUOTE_LITERAL, a JSON object key), "json" for to_json's
 * (JSON constructors and aggregates, ARRAY, whose values are JSON text here), undefined for an
 * argument no rendering reads.
 */
function timestampTextStyle(
  expression: Extract<Expression, { kind: "call" }>,
  index: number,
): "text" | "json" | undefined {
  switch (expression.name) {
    case "CAST": {
      const target = expression.arguments[1];
      return index === 0 && target?.kind === "literal" && target.value === "string"
        ? "text"
        : undefined;
    }
    case "CONCAT":
    case "CONCAT_WS":
      return "text";
    case "FORMAT":
      return index > 0 ? "text" : undefined;
    case "QUOTE_LITERAL":
      return index === 0 ? "text" : undefined;
    // MINNOW_ARRAY_ELEMENT is ARRAY_AGG's element, held in the array's JSON text as ARRAY's
    // members are.
    case "TO_JSON":
    case "JSON_ARRAY":
    case "ARRAY":
    case "MINNOW_ARRAY_ELEMENT":
      return "json";
    case "JSON_ARRAYAGG":
      return index === 0 ? "json" : undefined;
    case "JSON_OBJECT":
      // PostgreSQL writes a datetime key in its JSON form too, `{"2026-01-02T03:04:05":1}`.
      return "json";
    default:
      return undefined;
  }
}

function timestampTextCall(operand: Expression, style: "text" | "json"): Expression {
  return {
    kind: "call",
    name: "MINNOW_TIMESTAMP_TEXT",
    arguments: [operand, { kind: "literal", value: style }],
  };
}

/**
 * Wraps the `timestamp without time zone` operands one node renders as text or JSON. A Date
 * carries no type, and every stored datetime is an instant, so a rendering otherwise writes the
 * `timestamp with time zone` form; this is where the compiler, which knows the operand's type,
 * says otherwise. `timestamp || timestamp` keeps both sides as they are: PostgreSQL has no
 * such operator, and the runtime refusal stands.
 */
function timestampTextSite(
  node: Expression,
  column: (reference: string) => DatetimeTypeKind | undefined,
  tables: ((table: string) => DatetimeColumns | undefined) | undefined,
): Expression {
  const local = (operand: Expression): boolean =>
    datetimeTypeKind(operand, column, tables) === "local";
  if (node.kind === "binary" && node.operator === "||") {
    const left = local(node.left);
    const right = local(node.right);
    if (left === right) return node;
    return {
      ...node,
      left: left ? timestampTextCall(node.left, "text") : node.left,
      right: right ? timestampTextCall(node.right, "text") : node.right,
    };
  }
  if (node.kind !== "call") return node;
  // TO_CHAR writes a timestamp without time zone's TZ field as nothing.
  if (node.name === "TO_CHAR" && node.arguments[0] !== undefined && local(node.arguments[0])) {
    return { ...node, name: "MINNOW_TO_CHAR_LOCAL" };
  }
  let wrapped: Expression[] | undefined;
  node.arguments.forEach((argument, index) => {
    const style = timestampTextStyle(node, index);
    if (style === undefined || !local(argument)) return;
    wrapped ??= [...node.arguments];
    wrapped[index] = timestampTextCall(argument, style);
  });
  if (wrapped === undefined) return node;
  const mapped = { ...node, arguments: wrapped };
  copyJsonCall(node, mapped);
  return mapped;
}

/**
 * Marks the timestamp-without-time-zone operands of every text and JSON rendering in one
 * expression, children first, subquery blocks included. Returns the expression, rebuilt only
 * where something changed; nested blocks and window clauses are rewritten in place.
 */
export function annotateTimestampText(
  expression: Expression,
  column: (reference: string) => DatetimeTypeKind | undefined = () => undefined,
  tables?: (table: string) => DatetimeColumns | undefined,
): Expression {
  if (expression.kind === "subquery" || expression.kind === "exists") {
    annotatePlanTimestampText(expression.block, tables);
    return expression;
  }
  const visit = (child: Expression): Expression => annotateTimestampText(child, column, tables);
  if (expression.kind === "window") {
    return mapWindowExpression(expression, visit, true);
  }
  let replacements: Map<Expression, Expression> | undefined;
  for (const child of childExpressions(expression)) {
    const next = visit(child);
    if (next === child) continue;
    replacements ??= new Map();
    replacements.set(child, next);
  }
  const node =
    replacements === undefined
      ? expression
      : mapChildExpressions(expression, (child) => replacements.get(child) ?? child);
  return timestampTextSite(node, column, tables);
}

/**
 * Marks timestamp text throughout a plan, nested blocks first. Without a catalog the TIMESTAMP
 * constants, casts, and functions are known, and so are a derived source's outputs; with one,
 * `date_column + INTERVAL '1 day'` is too.
 */
export function annotatePlanTimestampText(
  plan: CompiledQuery,
  tables?: (table: string) => DatetimeColumns | undefined,
): void {
  forEachNestedBlock(plan, (nested) => annotatePlanTimestampText(nested, tables));
  const resolver = blockColumnDatetimeResolver(plan, tables);
  mapBlockExpressions(plan, (expression) => annotateTimestampText(expression, resolver, tables));
}

/**
 * Whether catalog binding could still mark timestamp text in this plan: an unmarked rendering
 * whose operand would be a timestamp without time zone if its columns were DATEs (`day +
 * INTERVAL '1 day'`), or were TIMESTAMP columns or a view's timestamp-without-time-zone outputs
 * — in this block or inside a scalar subquery it renders (`(SELECT MAX(at) FROM t)::text`).
 * Plans without one need no clone at bind time.
 */
export function planMayHaveTimestampText(plan: CompiledQuery): boolean {
  const optimisticDate = (): DatetimeTypeKind => "date";
  const everyColumnDate = (): DatetimeColumns => EVERY_COLUMN_DATE;
  const optimisticLocal = (): DatetimeTypeKind => "local";
  const everyColumnLocal = (): DatetimeColumns => EVERY_COLUMN_LOCAL;
  const state = { found: false };
  const probe = (expression: Expression): void => {
    if (state.found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (planMayHaveTimestampText(expression.block)) state.found = true;
      return;
    }
    if (
      timestampTextSite(expression, optimisticDate, everyColumnDate) !== expression ||
      timestampTextSite(expression, optimisticLocal, everyColumnDate) !== expression ||
      timestampTextSite(expression, optimisticLocal, everyColumnLocal) !== expression
    ) {
      state.found = true;
      return;
    }
    childExpressions(expression).forEach(probe);
  };
  forEachNestedBlock(plan, (nested) => {
    if (!state.found && planMayHaveTimestampText(nested)) state.found = true;
  });
  if (!state.found) forEachBlockExpression(plan, probe);
  return state.found;
}

/**
 * PostgreSQL folds an unquoted identifier to lower case, so `SELECT ID FROM USERS` reads the
 * table `users` and its column `id`. Minnow keeps the written spelling and resolves it exactly,
 * which is what a catalog created through the typed API (where `Orders` is a legal name)
 * relies on. This pass gives both: a table or column name that resolves exactly is left alone,
 * and one that does not is read as the unique catalog name that matches it case-insensitively.
 * Only plain tables and their columns are folded; derived sources expose their aliases as
 * written. Returns the same plan when nothing needed folding, so cached plans stay untouched.
 *
 * next/ reads a name in its folded case, so this is only its fallback, for a name that would else
 * be an error. A name that this query or one around it has is not folded, nor is a quoted one, and
 * only a table's own name is a qualifier in another case: an alias is a quoted name. `named` tells
 * whether a query around `plan` has the name.
 */
export function foldIdentifierCase(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, readonly string[]>,
  named: (reference: string) => boolean = () => false,
): CompiledQuery {
  // Exact names are overwhelmingly common. Build the catalog-wide fallback index only when a
  // source misses exact lookup; otherwise even `SELECT COUNT(*) FROM t` becomes O(table count).
  let lowerTables: ReadonlyMap<string, readonly string[]> | undefined;
  const caseInsensitiveTables = (): ReadonlyMap<string, readonly string[]> => {
    if (lowerTables !== undefined) return lowerTables;
    const indexed = new Map<string, string[]>();
    for (const name of tables.keys()) {
      const lowered = name.toLowerCase();
      const bucket = indexed.get(lowered);
      if (bucket === undefined) indexed.set(lowered, [name]);
      else bucket.push(name);
    }
    lowerTables = indexed;
    return indexed;
  };
  // PostgreSQL's own reading — the lower-cased name — wins when it exists (`NAME` over a table
  // with both `Name` and `name` is `name`); otherwise a unique case-insensitive match.
  const foldTable = (name: string): string | undefined => {
    if (tables.has(name)) return undefined;
    const lowered = name.toLowerCase();
    if (tables.has(lowered)) return lowered;
    const candidates = caseInsensitiveTables().get(lowered);
    return candidates?.length === 1 ? candidates[0] : undefined;
  };
  const foldColumn = (columns: readonly string[], name: string): string | undefined => {
    if (columns.includes(name)) return undefined;
    const lowered = name.toLowerCase();
    if (columns.includes(lowered)) return lowered;
    const matches = columns.filter((column) => column.toLowerCase() === lowered);
    return matches.length === 1 ? matches[0] : undefined;
  };
  const pass = { probing: true, needed: false };
  /** A query's sources and those of the queries around it. */
  interface Level {
    readonly sources: readonly TableSource[];
    readonly outer: Level | undefined;
  }
  const columnsOf = (name: string): readonly string[] | undefined =>
    tables.get(name) ?? tables.get(foldTable(name) ?? name);
  // A source's columns are asked for once its own query is folded, so they stay as they are.
  const known = new Map<TableSource, readonly string[]>();
  const sourceColumns = (source: TableSource): readonly string[] => {
    let columns = known.get(source);
    if (columns === undefined) {
      columns = recordDeclaredTypes
        ? (sourceNames(source, columnsOf) ?? [])
        : (source.columnAliases ?? writtenColumns(source));
      known.set(source, columns);
    }
    return columns;
  };
  const writtenColumns = (source: TableSource): readonly string[] => {
    const aliases = (block: CompiledQuery | undefined): string[] =>
      block?.select.map((item) => item.alias) ?? [];
    if (source.derived !== undefined) return aliases(source.derived);
    if (source.union !== undefined) return aliases(source.union.blocks[0]);
    if (source.windowed !== undefined)
      return [
        ...aliases(source.windowed.block),
        ...source.windowed.windows.map((window) => window.alias),
      ];
    if (source.recursive !== undefined) return [];
    return tables.get(source.table) ?? [];
  };
  /** Whether a query around this one has the name, which then means that. */
  const namedOutside = (reference: string, outer: Level | undefined): boolean => {
    if (!recordDeclaredTypes) return false;
    const separator = reference.indexOf(".");
    for (let at = outer; at !== undefined; at = at.outer)
      if (
        separator === -1
          ? at.sources.some((source) => sourceColumns(source).includes(reference))
          : at.sources.some((source) => source.alias === reference.slice(0, separator))
      )
        return true;
    return named(reference);
  };
  const foldsAsQualifier = (source: TableSource): boolean =>
    !recordDeclaredTypes ||
    (source.derived === undefined &&
      source.cte === undefined &&
      !hasExplicitSourceAlias(source) &&
      identifierSource(source) === undefined);
  const rewriteBlock = (block: CompiledQuery, outer?: Level): void => {
    if (pass.probing && pass.needed) return;
    const sources = [block.base, ...block.joins];
    const visitNested = (nested: CompiledQuery): void => {
      rewriteBlock(nested, outer);
    };
    sources.forEach((source, index) => {
      if (source.lateral !== true) visitNestedSourceBlocks(source, visitNested);
      else {
        const left: Level = { sources: sources.slice(0, index), outer };
        visitNestedSourceBlocks(source, (nested) => {
          rewriteBlock(nested, left);
        });
      }
    });
    const level: Level = { sources, outer };
    const aliasRenames = new Map<string, string>();
    for (const source of sources) {
      const plain =
        source.derived === undefined &&
        source.union === undefined &&
        source.windowed === undefined &&
        source.recursive === undefined;
      if (!plain || identifierSource(source) !== undefined) continue;
      const folded = foldTable(source.table);
      if (folded === undefined) continue;
      if (pass.probing) {
        pass.needed = true;
        return;
      }
      const aliasWasTable = source.alias === source.table;
      source.table = folded;
      if (aliasWasTable) {
        aliasRenames.set(source.alias, folded);
        source.alias = folded;
      }
    }
    const foldReference = (reference: string): string | undefined => {
      const separator = reference.indexOf(".");
      if (separator !== -1) {
        const qualifier = reference.slice(0, separator);
        const name = reference.slice(separator + 1);
        let source = sources.find((candidate) => candidate.alias === qualifier);
        let foldedQualifier: string | undefined;
        if (source === undefined) {
          const lowered = qualifier.toLowerCase();
          const matches = sources.filter(
            (candidate) => foldsAsQualifier(candidate) && candidate.alias.toLowerCase() === lowered,
          );
          if (matches.length !== 1 || namedOutside(reference, outer)) return undefined;
          source = matches[0];
          foldedQualifier = source?.alias;
        }
        if (source === undefined) return undefined;
        const columns = sourceColumns(source);
        const foldedName = columns.includes(name) ? undefined : foldColumn(columns, name);
        if (foldedQualifier === undefined && foldedName === undefined) return undefined;
        return `${foldedQualifier ?? qualifier}.${foldedName ?? name}`;
      }
      if (sources.some((source) => sourceColumns(source).includes(reference))) return undefined;
      const folded = sources
        .map((source) => foldColumn(sourceColumns(source), reference))
        .filter((name): name is string => name !== undefined);
      return folded.length === 1 && !namedOutside(reference, outer) ? folded[0] : undefined;
    };
    // An ORDER BY name that is an output alias keeps that meaning, as it does in PostgreSQL:
    // `LOWER(name) AS NAME … ORDER BY NAME` orders by the alias, not the folded column.
    const aliases = new Set(
      block.select
        .filter((item) => !isAnonymousExpressionItem(item))
        .map((item) => {
          const sep = item.alias.indexOf(NUL);
          return sep > 0 ? item.alias.slice(0, sep) : item.alias;
        }),
    );
    const orderByAliases = new Set(
      block.orderBy
        .map((order) => order.expression)
        .filter(
          (expression) =>
            expression.kind === "column" &&
            (isResolvedOrderTarget(expression) || aliases.has(expression.reference)),
        ),
    );
    // So does a GROUP BY name that no source has.
    if (recordDeclaredTypes)
      for (const group of block.groupBy)
        if (group.kind === "column" && aliases.has(group.reference)) orderByAliases.add(group);
    // A bare column's written spelling, so an implicit output name can follow the fold.
    const writtenNames = block.select.map((item) =>
      item.expression.kind === "column"
        ? (identifierSource(item.expression)?.parts.at(-1) ??
          bareColumnName(item.expression.reference))
        : undefined,
    );
    const foldedExprs = new WeakSet();
    const rewrite = (expression: Expression): void => {
      if (foldedExprs.has(expression)) return;
      foldedExprs.add(expression);
      if (expression.kind === "column") {
        if (
          orderByAliases.has(expression) ||
          identifierSource(expression) !== undefined ||
          (recordDeclaredTypes && rowFieldSource(expression) !== undefined)
        )
          return;
        const folded = foldReference(expression.reference);
        if (folded === undefined) return;
        if (pass.probing) pass.needed = true;
        else expression.reference = folded;
        return;
      }
      if (expression.kind === "wildcard") {
        if (expression.table === undefined) return;
        const exact = sources.some((source) => source.alias === expression.table);
        if (exact) return;
        if (identifierSource(expression) !== undefined) return;
        const lowered = expression.table.toLowerCase();
        const matches = sources.filter(
          (source) => foldsAsQualifier(source) && source.alias.toLowerCase() === lowered,
        );
        if (matches.length !== 1) return;
        if (pass.probing) pass.needed = true;
        else expression.table = matches[0]?.alias ?? expression.table;
        return;
      }
      if (expression.kind === "subquery" || expression.kind === "exists") {
        rewriteBlock(expression.block, level);
        return;
      }
      forEachChildExpression(expression, rewrite);
    };
    forEachBlockExpression(block, rewrite);
    for (const owner of [block, block.base]) {
      const scopes = recordedJoinScopesOf(owner);
      if (scopes.length === 0) continue;
      for (const entry of scopes) rewrite(entry.expr);
      if (!pass.probing && aliasRenames.size > 0) {
        recordJoinScopes(
          owner,
          scopes.map((entry) => ({
            expr: entry.expr,
            visibleAliases: entry.visibleAliases.map((alias) => aliasRenames.get(alias) ?? alias),
            ...(entry.hoisted === true ? { hoisted: true as const } : {}),
          })),
        );
      }
    }
    if (!pass.probing && aliasRenames.size > 0) {
      for (const join of block.joins) {
        const leftAliases = joinLeftAliasesOf(join);
        if (leftAliases !== undefined) {
          markJoinLeftAliases(
            join,
            leftAliases.map((alias) => aliasRenames.get(alias) ?? alias),
          );
        }
        const joinAliases = scopedAliasesOf(join);
        if (joinAliases !== undefined) {
          markScopedAliases(
            join,
            joinAliases.map((alias) => aliasRenames.get(alias) ?? alias),
          );
        }
        if (join.on !== undefined) {
          const onAliases = scopedAliasesOf(join.on);
          if (onAliases !== undefined) {
            markScopedAliases(
              join.on,
              onAliases.map((alias) => aliasRenames.get(alias) ?? alias),
            );
          }
        }
      }
      for (const predicate of block.predicates) {
        const predAliases = scopedAliasesOf(predicate);
        if (predAliases !== undefined) {
          markScopedAliases(
            predicate,
            predAliases.map((alias) => aliasRenames.get(alias) ?? alias),
          );
        }
      }
    }
    // A bare column's implicit output name is the folded name, as PostgreSQL's would be:
    // `SELECT ID` over `users` returns a column called `id`. A written alias (`a AS "A"`) is
    // the user's spelling and stays.
    if (!pass.probing) {
      block.select.forEach((item, index) => {
        if (item.expression.kind !== "column") return;
        const name =
          identifierSource(item.expression)?.parts.at(-1) ??
          bareColumnName(item.expression.reference);
        if (item.alias !== name && item.alias === writtenNames[index]) item.alias = name;
      });
    }
  };
  rewriteBlock(plan);
  if (!pass.needed) return plan;
  const cloned = clonePlanRoot(plan);
  pass.probing = false;
  rewriteBlock(cloned);
  return cloned;
}

/**
 * A table alias used as a value — `json_agg(agg)`, `to_json(obj)`, `row_to_json(u)` — is the
 * row as a JSON object in PostgreSQL. The reference is expanded here, once the catalog is
 * known, into JSON_OBJECT over the source's columns in declaration order, so the aggregate and
 * constructor paths see a scalar document. Only an alias of the same block that names no column
 * expands; a bare name that is also a column stays that column. In next/ that is a column of any
 * query around the block too, and `named` tells whether a query around `plan` has the name.
 */
export function expandRowReferences(
  plan: CompiledQuery,
  tableColumns: (table: string) => readonly string[] | undefined,
  named: (reference: string) => boolean = () => false,
): CompiledQuery {
  const pass = { probing: true, needed: false };
  const sourceColumns = (source: TableSource): readonly string[] => {
    if (source.columnAliases !== undefined) return source.columnAliases;
    return sourceWildcardColumns(source, tableColumns) ?? [];
  };
  const columnsKnown = (source: TableSource): boolean =>
    source.columnAliases !== undefined ||
    isNoFromSource(source) ||
    sourceWildcardColumns(source, tableColumns) !== undefined;
  /** A query's sources and those of the queries around it: linked, so nesting copies no list. */
  interface Level {
    readonly sources: readonly TableSource[];
    readonly outer: Level | undefined;
  }
  let enclosing: Level | undefined;
  const names = (sources: readonly TableSource[], reference: string): boolean =>
    sources.some((candidate) => sourceColumns(candidate).includes(reference));
  const rewriteBlock = (block: CompiledQuery): void => {
    if (pass.probing && pass.needed) return;
    const sources = [block.base, ...block.joins];
    const outer = enclosing;
    sources.forEach((source, index) => {
      if (recordDeclaredTypes && source.lateral === true)
        enclosing = { sources: sources.slice(0, index), outer };
      visitNestedSourceBlocks(source, rewriteBlock);
      enclosing = outer;
    });
    const level: Level = { sources, outer };
    const rewriteSubquery = (inner: CompiledQuery): void => {
      enclosing = level;
      rewriteBlock(inner);
      enclosing = outer;
    };
    // A bare ORDER BY name is an output column first, as in PostgreSQL: `SELECT a.n AS a FROM t a
    // ORDER BY a` orders by the selected value, not by the row of the source aliased a.
    const outputNames = new Set(block.select.map((item) => item.alias));
    const orderOutputs = new Set<Expression>(
      block.orderBy
        .map((order) => order.expression)
        .filter(
          (expression) =>
            expression.kind === "column" &&
            !expression.reference.includes(".") &&
            outputNames.has(expression.reference),
        ),
    );
    // So is a GROUP BY name that no source has a column of.
    if (recordDeclaredTypes)
      for (const group of block.groupBy)
        if (group.kind === "column" && outputNames.has(group.reference)) orderOutputs.add(group);
    const rowObject = (reference: string): Expression | undefined => {
      if (reference.includes(".")) return undefined;
      const aliased = (candidate: TableSource): boolean => candidate.alias === reference;
      const source = sources.find(aliased);
      let scalarSource = source;
      for (let at = outer; at !== undefined && scalarSource === undefined; at = at.outer)
        scalarSource = at.sources.find(aliased);
      if (scalarSource === undefined || names(sources, reference)) return undefined;
      const scalar = scalarRowsColumn(scalarSource);
      if (scalar !== undefined) {
        // A column of any enclosing query comes before a source's row, as in PostgreSQL, so this
        // waits for the pass that knows every table's columns.
        for (let at: Level | undefined = level; at !== undefined; at = at.outer)
          if (names(at.sources, reference) || !at.sources.every(columnsKnown)) return undefined;
        return { kind: "column", reference: `${scalarSource.alias}.${scalar}` };
      }
      if (source === undefined) return undefined;
      if (recordDeclaredTypes) {
        // As above: a row whose columns a list gives is known before the tables beside it are.
        for (let at: Level | undefined = level; at !== undefined; at = at.outer)
          if (names(at.sources, reference) || !at.sources.every(columnsKnown)) return undefined;
        if (named(reference)) return undefined;
      }
      const columns = sourceColumns(source);
      if (recordDeclaredTypes && columns.some((name) => name === "*" || name.endsWith(".*")))
        return undefined;
      if (columns.length === 0 || columns.some((name) => isMinted(name))) return undefined;
      // The row of a table keeps the table's own names (PostgreSQL's composite type).
      const labels = !recordDeclaredTypes
        ? undefined
        : catalogSource(source)
          ? tableColumns(source.table)
          : sourceRowOutputNames(source, tableColumns);
      const call: Expression = {
        kind: "call",
        name: "JSON_OBJECT",
        arguments: columns.flatMap((name, ordinal) => {
          const field: Expression = { kind: "column", reference: `${source.alias}.${name}` };
          if (recordDeclaredTypes) rememberRowField(field, source.alias, ordinal);
          return [
            {
              kind: "literal",
              value: labels?.[ordinal] ?? name,
            },
            field,
          ];
        }),
      };
      if (recordDeclaredTypes) {
        rememberJsonCall(call, "ROW_OBJECT");
        rememberRowObject(call, source.alias);
      }
      return call;
    };
    if (pass.probing) {
      // The probe only reads: `mapChildExpressions` copies every node it maps, and writing
      // those copies back would replace the cached plan's expression objects on every query,
      // defeating the caches keyed on their identity (`cachedListMembership`).
      const probe = (expression: Expression): void => {
        if (pass.needed) return;
        if (expression.kind === "column") {
          if (!orderOutputs.has(expression) && rowObject(expression.reference) !== undefined) {
            pass.needed = true;
          }
          return;
        }
        if (expression.kind === "subquery" || expression.kind === "exists") {
          rewriteSubquery(expression.block);
          return;
        }
        forEachChildExpression(expression, probe);
      };
      forEachBlockExpression(block, probe);
      return;
    }
    const rewrite = (expression: Expression): Expression => {
      if (expression.kind === "column") {
        if (orderOutputs.has(expression)) return expression;
        return rowObject(expression.reference) ?? expression;
      }
      if (expression.kind === "subquery" || expression.kind === "exists") {
        rewriteSubquery(expression.block);
        return expression;
      }
      return mapChildExpressions(expression, rewrite);
    };
    mapBlockExpressions(block, rewrite);
  };
  rewriteBlock(plan);
  if (!pass.needed) return plan;
  const cloned = clonePlanRoot(plan);
  pass.probing = false;
  rewriteBlock(cloned);
  return cloned;
}

/**
 * PostgreSQL's functional-dependency rule (SQL:2003 T301): once a table's whole primary key is
 * in GROUP BY, any other column of that table may appear ungrouped, because the key determines
 * the row. Minnow's executors group by the listed expressions only, so such a column is added
 * to GROUP BY here — the groups are unchanged, since the key already separates every row — and
 * the containment check then accepts it. Only plain table sources with a declared key
 * qualify; a derived table exposes no key. Returns the same plan when nothing needed adding.
 */
export function extendGroupByWithKeyDependents(
  plan: CompiledQuery,
  keyColumns: (table: string) => readonly string[] | undefined,
  tableColumns: (table: string) => readonly string[] | undefined = keyColumns,
  /** The columns of this query that a subquery in it reads, which must be grouped too. */
  outsideColumns: (subquery: CompiledQuery) => readonly Expression[] = () => [],
): CompiledQuery {
  const pass = { probing: true, needed: false };
  const rewriteBlock = (block: CompiledQuery): void => {
    if (pass.probing && pass.needed) return;
    forEachNestedBlock(block, rewriteBlock);
    const visitSubqueries = (expression: Expression): void => {
      if (expression.kind === "subquery" || expression.kind === "exists") {
        rewriteBlock(expression.block);
        return;
      }
      childExpressions(expression).forEach(visitSubqueries);
    };
    forEachBlockExpression(block, visitSubqueries);
    if (block.groupBy.length === 0) return;
    const sources = [block.base, ...block.joins];
    const multipleSources = sources.length > 1;
    const groupedIdentities = new Set(
      block.groupBy.map((expression) => encodeQueryIdentity(expression)),
    );
    let otherSourceColumns: Map<TableSource, ReadonlySet<string> | undefined> | undefined;
    const unqualifiedColumnUniqueTo = (colName: string, target: TableSource): boolean => {
      if (!multipleSources) return true;
      if (otherSourceColumns === undefined) {
        otherSourceColumns = new Map();
        for (const s of sources) {
          const cols = sourceWildcardColumns(s, tableColumns);
          otherSourceColumns.set(s, cols === undefined ? undefined : new Set(cols));
        }
      }
      for (const s of sources) {
        if (s === target) continue;
        const cols = otherSourceColumns.get(s);
        if (cols === undefined || cols.has(colName)) return false;
      }
      return true;
    };
    const groupMatchesSourceColumn = (
      expr: Expression,
      source: TableSource,
      columns: readonly string[],
      colName: string,
    ): boolean => {
      if (expr.kind !== "column") return false;
      const field = rowFieldSource(expr);
      if (field !== undefined) {
        return field.qualifier === source.alias && columns[field.ordinal] === colName;
      }
      const parts = columnExprParts(expr);
      if (parts === undefined) return false;
      if (parts.qualifier !== undefined) {
        return parts.qualifier === source.alias && parts.column === colName;
      }
      return parts.column === colName && unqualifiedColumnUniqueTo(colName, source);
    };
    const selectAliases = new Set(block.select.map((item) => item.alias));
    const additions: Expression[] = [];
    for (const source of sources) {
      const plain =
        source.derived === undefined &&
        source.union === undefined &&
        source.windowed === undefined &&
        source.recursive === undefined &&
        source.columnAliases === undefined;
      if (!plain) continue;
      const key = keyColumns(source.table);
      if (key === undefined || key.length === 0) continue;
      const columns = tableColumns(source.table) ?? key;
      const keyGrouped = key.every((column) =>
        block.groupBy.some((expr) => groupMatchesSourceColumn(expr, source, columns, column)),
      );
      if (!keyGrouped) continue;
      // Every ungrouped plain column reference to this source, outside aggregates, is dependent.
      const referenced = new Map<string, Expression>();
      const collect = (expression: Expression, insideAggregate: boolean): void => {
        if (expression.kind === "column") {
          const idKey = encodeQueryIdentity(expression);
          if (insideAggregate || groupedIdentities.has(idKey)) return;
          const field = rowFieldSource(expression);
          if (field !== undefined) {
            if (field.qualifier !== source.alias) return;
            const colName = columns[field.ordinal];
            if (colName === undefined) return;
            if (!referenced.has(idKey)) referenced.set(idKey, expression);
            return;
          }
          const parts = columnExprParts(expression);
          if (parts === undefined) return;
          if (parts.qualifier !== undefined) {
            if (parts.qualifier !== source.alias || !columns.includes(parts.column)) return;
          } else {
            if (!columns.includes(parts.column) || !unqualifiedColumnUniqueTo(parts.column, source))
              return;
          }
          if (!referenced.has(idKey)) referenced.set(idKey, expression);
          return;
        }
        if (expression.kind === "subquery" || expression.kind === "exists") {
          for (const read of outsideColumns(expression.block)) collect(read, insideAggregate);
          return;
        }
        const aggregate =
          insideAggregate ||
          (expression.kind === "call" && aggregateNames.has(expression.name as AggregateName));
        childExpressions(expression).forEach((child) => collect(child, aggregate));
      };
      for (const item of block.select) collect(item.expression, false);
      for (const predicate of block.having) {
        collect(predicate.left, false);
        collect(predicate.right, false);
      }
      for (const order of block.orderBy) {
        if (order.expression.kind === "column") {
          const parts = columnExprParts(order.expression);
          if (
            parts !== undefined &&
            parts.qualifier === undefined &&
            selectAliases.has(parts.column)
          )
            continue;
        }
        collect(order.expression, false);
      }
      for (const [idKey, expr] of referenced) {
        if (pass.probing) {
          pass.needed = true;
          return;
        }
        groupedIdentities.add(idKey);
        additions.push(clonePlanTree(expr));
      }
    }
    if (additions.length > 0) block.groupBy = [...block.groupBy, ...additions];
  };
  rewriteBlock(plan);
  if (!pass.needed) return plan;
  const cloned = clonePlanRoot(plan);
  pass.probing = false;
  rewriteBlock(cloned);
  return cloned;
}

/**
 * Rewrites every expression slot of one block in place, the writing counterpart to
 * `forEachBlockExpression`. The mapper receives each root expression and returns its
 * replacement; returning the same object leaves the slot untouched.
 */
export function mapBlockExpressions(
  block: CompiledQuery,
  map: (expression: Expression) => Expression,
): void {
  for (const item of block.select) item.expression = map(item.expression);
  for (const predicate of [...block.predicates, ...block.having]) {
    predicate.left = map(predicate.left);
    predicate.right = map(predicate.right);
  }
  block.groupBy = block.groupBy.map(map);
  for (const order of block.orderBy) order.expression = map(order.expression);
  for (const join of block.joins) {
    join.left = map(join.left);
    join.right = map(join.right);
    if (join.on !== undefined) join.on = map(join.on);
  }
}

/**
 * Replaces CURRENT_DATE / CURRENT_TIMESTAMP / LOCALTIME with one reading of the clock, so that
 * every row of one execution — and both executors — see a single instant. Plans that never
 * mention them are returned untouched, which is every plan the parser did not flag.
 */
export function resolveStatementDatetimes(
  plan: CompiledQuery,
  now: Date = new Date(),
): CompiledQuery {
  if (plan.usesStatementDatetime !== true) return plan;
  const iso = dateIsoString(now);
  const values = new Map<string, Expression>([
    [
      "CURRENT_DATE",
      {
        kind: "literal",
        value: dateDomainValue(iso.slice(0, 10)),
        internalSqlValue: true,
        sqlDomain: { kind: "date" },
      },
    ],
    ["CURRENT_TIMESTAMP", { kind: "literal", value: copyDate(now) }],
    ["LOCALTIME", { kind: "literal", value: iso.slice(11, 19) }],
  ]);
  const resolved = clonePlanRoot(plan);
  const substitute = (expression: Expression): Expression => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      resolveBlock(expression.block);
      return expression;
    }
    if (expression.kind === "call" && values.has(expression.name)) {
      const value = values.get(expression.name);
      return value === undefined
        ? { kind: "literal", value: null }
        : value.kind === "literal"
          ? { ...value }
          : value;
    }
    if (expression.kind === "window") {
      return mapWindowExpression(expression, substitute, true);
    }
    return mapChildExpressions(expression, substitute);
  };
  const resolveBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, resolveBlock);
    mapBlockExpressions(block, substitute);
  };
  resolveBlock(resolved);
  delete resolved.usesStatementDatetime;
  return resolved;
}

/** One top-level full-text MATCH conjunct of a plan, with its resolved column expressions. */
interface FtsMatchConjunct {
  columns: Expression[];
  query: string;
}

/**
 * The plan's top-level `MATCH ... AGAINST` conjuncts — the ones index pruning may exploit,
 * because every result row must satisfy them. This is the sole authority on how a bare MATCH
 * appears in `plan.predicates`: `splitCondition` wraps non-comparison booleans as
 * `IS TRUE` predicates, and a test pins that pairing so an optimizer or parser change that
 * rewraps the conjunct fails loudly instead of silently disabling pruning. Unexpanded `"*"`
 * documents and negated/OR-wrapped matches are deliberately excluded.
 */
export function topLevelFtsMatchConjuncts(plan: CompiledQuery): FtsMatchConjunct[] {
  return plan.predicates.flatMap((predicate) =>
    predicate.operator === "IS TRUE" &&
    predicate.left.kind === "fts" &&
    predicate.left.op === "match" &&
    predicate.left.columns !== "*"
      ? [{ columns: predicate.left.columns, query: predicate.left.query }]
      : [],
  );
}

/**
 * True when the plan reads anything beyond its single flat base scan: a nested block (derived
 * table, set-operation branch, windowed or recursive source) or a subquery/EXISTS expression.
 * Selectivity proofs that reason only about the base scan's predicates (the live-query zone
 * gate) are unsound for such plans — a change the base predicates reject can still shift a
 * value the nested read produces — so they must widen to "can affect".
 */
export function planReadsBeyondSingleScan(plan: CompiledQuery): boolean {
  let found = false;
  forEachNestedBlock(plan, () => {
    found = true;
  });
  const check = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      found = true;
      return;
    }
    childExpressions(expression).forEach(check);
  };
  forEachBlockExpression(plan, check);
  return found;
}

/** True when any expression in the plan or its nested blocks is a full-text node. */
export function planContainsFts(plan: CompiledQuery, op?: "match" | "bm25"): boolean {
  let found = false;
  const expressionHasFts = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "fts") {
      found ||= op === undefined || expression.op === op;
      return;
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      found ||= planContainsFts(expression.block, op);
      return;
    }
    childExpressions(expression).forEach(expressionHasFts);
  };
  forEachNestedBlock(plan, (nested) => {
    if (!found) found = planContainsFts(nested, op);
  });
  forEachBlockExpression(plan, expressionHasFts);
  return found;
}

/**
 * Expands every `MATCH(*)`/`BM25(*)` in the plan into the single scan source's searchable
 * columns (string, number, datetime — booleans are excluded from documents), and enforces the
 * v1 restriction that a full-text document draws from exactly one base table source. Runs at
 * prepare time when the catalog is known. Copy-on-write: plans without full-text nodes pass
 * through untouched, and full-text plans are cloned before rewriting — the input is often the
 * compile cache's own copy (subquery resolution returns the original plan when it has nothing
 * to resolve), and freezing an expansion into the cache would pin a stale column list across
 * later migrations.
 */
export function expandFtsColumns(
  plan: CompiledQuery,
  searchableColumnsFor: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  if (!planContainsFts(plan)) return plan;
  plan = clonePlanRoot(plan);
  const expand = (expression: Expression, block: CompiledQuery): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      expandBlock(expression.block);
      return;
    }
    if (expression.kind !== "fts") {
      for (const child of childExpressions(expression)) expand(child, block);
      return;
    }
    if (block.base.derived !== undefined || block.base.union !== undefined) {
      throw new TypeError("Full-text search requires a scanned base table");
    }
    if (expression.columns !== "*") return;
    if (block.joins.length > 0) {
      throw new TypeError(
        "Full-text search over every column requires a single-table query; name the columns explicitly",
      );
    }
    const names = searchableColumnsFor(block.base.table);
    if (names === undefined || names.length === 0) {
      throw new TypeError(`Full-text search found no searchable columns: ${block.base.table}`);
    }
    expression.columns = names.map((name) => ({ kind: "column", reference: name }));
  };
  const expandBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, expandBlock);
    forEachBlockExpression(block, (expression) => {
      expand(expression, block);
    });
  };
  expandBlock(plan);
  return plan;
}

/**
 * Annotates `AVG(column)` and `QUOTE_LITERAL(column)` in this block with the argument column's
 * declared NUMERIC scale, resolved against the given schemas. PostgreSQL floors an AVG's
 * internal division scale at the summed values' display scale; the canonical NUMERIC encoding
 * strips trailing fractional zeros, so without the annotation the divide cannot know the digits
 * a declared scale above its own selection would render, and the display padding would fabricate
 * zeros where PostgreSQL computes real digits. Runs where the catalog is known, per block —
 * nested blocks execute through their own schema-aware entry. Copy-on-write: plans without an
 * scale-sensitive call pass through untouched, and the input is often the compile cache's own object.
 */
export function annotateAvgArgumentScales(
  plan: CompiledQuery,
  schemas: ReadonlyMap<string, readonly SqlColumnSchema[]>,
): CompiledQuery {
  const needsScale = (expression: Expression): boolean =>
    (expression.kind === "call" &&
      (expression.name === "AVG" ||
        expression.name === "QUOTE_LITERAL" ||
        expression.name === "FORMAT")) ||
    childExpressions(expression).some(needsScale);
  const roots: Expression[] = [];
  forEachBlockExpression(plan, (expression) => roots.push(expression));
  if (!roots.some(needsScale)) return plan;
  plan = clonePlanRoot(plan);
  const sources = [plan.base, ...plan.joins];
  const declaredScale = (reference: string): number | undefined => {
    const parts = reference.split(".");
    const matches =
      parts.length === 2
        ? sources
            .filter(({ alias }) => alias === parts[0])
            .flatMap((source) =>
              (schemas.get(source.table) ?? []).filter(({ name }) => name === parts[1]),
            )
        : sources.flatMap((source) =>
            (schemas.get(source.table) ?? []).filter(({ name }) => name === parts[0]),
          );
    const domain = matches.length === 1 ? matches[0]?.sqlDomain : undefined;
    return domain?.kind === "numeric" ? domain.scale : undefined;
  };
  const annotate = (expression: Expression): void => {
    if (expression.kind === "call") {
      const scales = scalarArgumentDisplayScales(expression, declaredScale);
      if (scales !== undefined) expression.argumentDisplayScales = scales;
    }
    if (expression.kind === "call" && expression.name === "AVG") {
      const argument = expression.arguments[0];
      if (argument?.kind === "column") {
        const scale = declaredScale(argument.reference);
        if (scale !== undefined && scale > 0) expression.avgArgumentScale = scale;
      }
    }
    for (const child of childExpressions(expression)) annotate(child);
  };
  forEachBlockExpression(plan, annotate);
  return plan;
}

/** Preserve the display scale consumed by SQL's textual numeric rendering functions. */
function scalarArgumentDisplayScales(
  expression: Expression,
  declaredScale?: (reference: string) => number | undefined,
): Array<number | null> | undefined {
  if (expression.kind !== "call" || !["QUOTE_LITERAL", "FORMAT"].includes(expression.name))
    return undefined;
  const scales = expression.arguments.map((argument) => {
    if (argument.kind === "column") return declaredScale?.(argument.reference) ?? null;
    if (argument.kind === "call" && argument.name === "CAST") {
      const target = argument.arguments[1];
      if (
        target?.kind === "literal" &&
        typeof target.value === "string" &&
        target.value.startsWith("numeric:")
      ) {
        const text = target.value.split(":")[2];
        if (text !== undefined && text !== "") return Number(text);
      }
    }
    return null;
  });
  return scales.some((scale) => scale !== null) ? scales : undefined;
}

/**
 * The exact fold of a constant arithmetic subtree, or undefined where none applies. PostgreSQL
 * types every decimal constant — and every integer constant too large for its integer types —
 * as NUMERIC, so arithmetic among constants happens in exact decimal space before any float8
 * context sees the result: `0.1 + 0.2` is exactly 0.3. A subtree folds when it is seeded by
 * such a constant (one carrying exact digits), or when safe-integer arithmetic would leave
 * the safe range.
 * Other unseeded arithmetic retains its historical number evaluation.
 */
function exactConstantFold(
  expression: Expression,
): { value: string | number | null; seeded: boolean } | undefined {
  if (expression.kind === "literal") {
    if (expression.exactText !== undefined) {
      return { value: exactNumericLiteral(expression.exactText), seeded: true };
    }
    const value = expression.value;
    if (typeof value === "string" && expression.sqlDomain?.kind === "numeric") {
      return isExactNumeric(value) ? { value, seeded: true } : undefined;
    }
    if (typeof value === "number" && Number.isFinite(value)) return { value, seeded: false };
    if (value === null) return { value: null, seeded: false };
    return undefined;
  }
  if (expression.kind !== "binary" || expression.operator === "||") return undefined;
  const left = exactConstantFold(expression.left);
  if (left === undefined) return undefined;
  const right = exactConstantFold(expression.right);
  if (right === undefined) return undefined;
  const promoteIntegers =
    !left.seeded &&
    !right.seeded &&
    typeof left.value === "number" &&
    typeof right.value === "number" &&
    Number.isSafeInteger(left.value) &&
    Number.isSafeInteger(right.value) &&
    ["+", "-", "*"].includes(expression.operator) &&
    !Number.isSafeInteger(
      expression.operator === "+"
        ? left.value + right.value
        : expression.operator === "-"
          ? left.value - right.value
          : left.value * right.value,
    );
  const seeded = left.seeded || right.seeded || promoteIntegers;
  if (left.value === null || right.value === null) return { value: null, seeded };
  if (
    expression.integer === true &&
    expression.operator === "/" &&
    typeof left.value === "number" &&
    typeof right.value === "number"
  ) {
    return { value: integerQuotient(left.value, right.value), seeded };
  }
  const folded = exactNumericBinary(
    expression.operator,
    promoteIntegers ? exactNumericValue(left.value) : left.value,
    promoteIntegers ? exactNumericValue(right.value) : right.value,
    0,
    false,
  );
  return folded === undefined ? undefined : { value: folded, seeded };
}

function mapWindowExpression(
  expression: Extract<Expression, { kind: "window" }>,
  visit: (expression: Expression) => Expression,
  inPlace = false,
): Extract<Expression, { kind: "window" }> {
  const target = inPlace
    ? expression
    : {
        ...expression,
        orderBy: expression.orderBy.map((order) => ({ ...order })),
      };
  target.partitionBy = expression.partitionBy.map(visit);
  for (const order of target.orderBy) order.expression = visit(order.expression);
  if (expression.argument !== undefined) target.argument = visit(expression.argument);
  return mapWindowInputs(expression, target, visit);
}

/**
 * Rewrites every seeded constant arithmetic subtree of this expression to its exact fold. A
 * folded value demotes back to an ordinary number literal when it reads back identically from
 * a Float64 — PostgreSQL's own cast when a numeric constant meets a float8 operand, and it
 * keeps every number-typed fast path — and stays a tagged exact-NUMERIC literal when the
 * number boundary would visibly round it. A fold that overflows its bounds is left unfolded
 * for execution to report.
 */
function resolveExactNumericConstants(expression: Expression): Expression {
  // Lowering types and folds constants itself, after overload resolution (PostgreSQL's types:
  // `9007199254740993 - 1` is bigint arithmetic, not a NUMERIC constant).
  if (
    recordDeclaredTypes &&
    expression.kind !== "subquery" &&
    expression.kind !== "exists" &&
    expression.kind !== "window"
  )
    return mapChildExpressions(expression, resolveExactNumericConstants);
  if (expression.kind === "call" && expression.name === "CAST") {
    const [source, target] = expression.arguments;
    if (source !== undefined && target?.kind === "literal" && target.value === "number-integer") {
      const exact = exactConstantFold(source);
      if (exact?.seeded === true && exact.value !== null) {
        return {
          ...expression,
          arguments: [
            {
              kind: "literal",
              value: exactNumericValue(exact.value),
              internalSqlValue: true,
              sqlDomain: { kind: "numeric" },
            },
            target,
          ],
        };
      }
    }
  }
  let folded: { value: string | number | null; seeded: boolean } | undefined;
  try {
    folded = exactConstantFold(expression);
  } catch {
    folded = undefined;
  }
  if (folded?.seeded === true) {
    // A seeded fold was typed NUMERIC by PostgreSQL's rules; the demoted number keeps that
    // typing so a later integer-division check never mistakes `2.0 * 3` for an integer.
    const value = folded.value;
    if (value === null) return { kind: "literal", value };
    if (typeof value === "number") return { kind: "literal", value, decimal: true };
    const fits = exactNumericAsNumber(value);
    if (fits !== undefined) return { kind: "literal", value: fits, decimal: true };
    return { kind: "literal", value, internalSqlValue: true, sqlDomain: { kind: "numeric" } };
  }
  if (expression.kind === "subquery" || expression.kind === "exists") {
    resolvePlanExactNumericConstants(expression.block);
    return expression;
  }
  if (expression.kind === "window") {
    return mapWindowExpression(expression, resolveExactNumericConstants);
  }
  const resolved = mapChildExpressions(expression, resolveExactNumericConstants);
  if (resolved.kind === "call") {
    const scales = scalarArgumentDisplayScales(resolved);
    if (scales !== undefined) return { ...resolved, argumentDisplayScales: scales };
  }
  return resolved;
}

/** Applies `resolveExactNumericConstants` to every expression of a plan, nested blocks included. */
function resolvePlanExactNumericConstants(plan: CompiledQuery): void {
  mapBlockExpressions(plan, resolveExactNumericConstants);
  forEachNestedBlock(plan, resolvePlanExactNumericConstants);
}

/**
 * The statement counterpart of `resolvePlanExactNumericConstants`: every expression slot a
 * mutation evaluates later. INSERT VALUES cells are absent because the parser evaluates them
 * to values on the spot, resolving each expression first.
 */
/**
 * A statement expression is typed before its constants fold: `SET a = 7 / 2` is integer
 * division, so the fold must see the mark, or it would store 3.5 where PostgreSQL stores 3.
 */
function resolveStatementExpression(expression: Expression): Expression {
  const marked = annotateTimestampText(expression);
  annotateIntegerDivision(marked);
  return resolveExactNumericConstants(marked);
}

function resolveStatementExactNumericConstants(statement: CompiledStatement): void {
  const resolve = resolveStatementExpression;
  if (statement.kind === "insert") {
    const conflict = statement.onConflict;
    if (conflict?.assignments !== undefined) {
      for (const assignment of conflict.assignments) {
        assignment.expression = resolve(assignment.expression);
      }
    }
    if (conflict?.where !== undefined) conflict.where = resolve(conflict.where);
    return;
  }
  if (statement.kind === "update" || statement.kind === "delete") {
    if (statement.kind === "update") {
      for (const assignment of statement.assignments) {
        assignment.expression = resolve(assignment.expression);
      }
    }
    for (const predicate of statement.predicates) {
      predicate.left = resolve(predicate.left);
      predicate.right = resolve(predicate.right);
    }
    if (statement.from !== undefined) {
      for (const predicate of statement.from.predicates) {
        predicate.left = resolve(predicate.left);
        predicate.right = resolve(predicate.right);
      }
      for (const join of statement.from.joins) {
        join.left = resolve(join.left);
        join.right = resolve(join.right);
        if (join.on !== undefined) join.on = resolve(join.on);
      }
    }
    return;
  }
  if (statement.kind === "merge") {
    statement.on = resolve(statement.on);
    for (const branch of statement.branches) {
      if (branch.condition !== undefined) branch.condition = resolve(branch.condition);
      if (branch.action.kind === "update") {
        for (const assignment of branch.action.assignments) {
          assignment.expression = resolve(assignment.expression);
        }
      }
      if (branch.action.kind === "insert") {
        branch.action.values = branch.action.values.map(resolve);
      }
    }
  }
}

function containsDistinctCount(expression: Expression): boolean {
  if (expression.kind === "call" && expression.distinct === true) return true;
  return childExpressions(expression).some(containsDistinctCount);
}

function containsWindow(expression: Expression): boolean {
  if (expression.kind === "window") return true;
  return childExpressions(expression).some(containsWindow);
}

export function orderedSetOverError(name: string): TypeError {
  return new TypeError(`OVER is not supported for ordered-set aggregate ${name.toLowerCase()}`);
}

/** Refuses a window function where none may stand; PostgreSQL reads the call before its place. */
function misplacedWindow(expressions: readonly Expression[], refusal: TypeError): TypeError {
  const orderedSet = (expression: Expression): string | undefined => {
    if (expression.kind === "window" && isOrderedSet(expression.name)) return expression.name;
    for (const child of childExpressions(expression)) {
      const found = orderedSet(child);
      if (found !== undefined) return found;
    }
    return undefined;
  };
  for (const expression of expressions) {
    const name = orderedSet(expression);
    if (name !== undefined) return orderedSetOverError(name);
  }
  return refusal;
}

export function isOrderedSet(name: string): name is "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE" {
  return name === "PERCENTILE_CONT" || name === "PERCENTILE_DISC" || name === "MODE";
}

/** Whether an expression still contains an unresolved GROUPING call (T433). */
function containsGrouping(expression: Expression): boolean {
  if (expression.kind === "call" && expression.name === "GROUPING") return true;
  return childExpressions(expression).some(containsGrouping);
}

function containsFtsExpression(expression: Expression): boolean {
  if (expression.kind === "fts") return true;
  return childExpressions(expression).some(containsFtsExpression);
}

/** Executes each derived or set-operation source with the row reference. */
function resolveDerivedRowTables(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
  memory?: QueryMemoryContext,
): ReadonlyMap<string, DatabaseRow[]> {
  const sources = [plan.base, ...plan.joins];
  const needsDual = sources.some(
    (source) => source.derived === undefined && source.table === DUAL_TABLE,
  );
  if (
    !needsDual &&
    !sources.some(
      (source) =>
        source.derived !== undefined ||
        source.union !== undefined ||
        source.windowed !== undefined ||
        source.recursive !== undefined,
    )
  ) {
    return tables;
  }
  const resolved = new Map(tables);
  if (needsDual) resolved.set(DUAL_TABLE, dualTableRows());
  for (const source of sources) {
    if (source.recursive !== undefined) {
      const { reference, base, step, all, series } = source.recursive;
      const first = executeRowQueryInternal(base, tables, memory);
      if (series !== undefined) {
        resolved.set(source.table, generateSeriesRows(series, first.rows, first.columns));
        continue;
      }
      const state = createRecursiveCteState(first, all);
      while (state.frontier.length > 0) {
        const stepTables = new Map(tables);
        stepTables.set(reference, state.frontier);
        state.absorb(executeRowQueryInternal(step, stepTables, memory));
      }
      resolved.set(source.table, state.rows);
      continue;
    }
    if (source.union !== undefined) {
      const results = source.union.blocks.map((block) =>
        executeRowQueryInternal(block, tables, memory),
      );
      resolved.set(source.table, combineUnionResults(results, source.union.ops).rows);
      continue;
    }
    if (source.windowed !== undefined) {
      const inner = executeRowQueryInternal(source.windowed.block, tables, memory);
      resolved.set(source.table, applyWindowFunctions(inner, source.windowed.windows).rows);
      continue;
    }
    if (source.derived === undefined) continue;
    resolved.set(source.table, executeRowQueryInternal(source.derived, tables, memory).rows);
  }
  return resolved;
}

function normalizeColumnarTables(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
): Map<string, ColumnarTable> {
  const requiredTables = new Set([plan.base.table, ...plan.joins.map((join) => join.table)]);
  const schemas = new Map(
    [...tables].map(([name, rows]) => [
      name,
      [...new Set(rows.flatMap((row) => Object.keys(row)))],
    ]),
  );
  const requestedColumns = referencedColumns(plan, schemas);
  return new Map(
    [...tables]
      .filter(([name]) => requiredTables.has(name))
      .map(([name, table]) => [
        name,
        columnarTableFromRows(name, table, requestedColumns.get(name) ?? [], false),
      ]),
  );
}

/** Correctness reference retained while the vector executor matures. */
export function executeRowQuery(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
): QueryResult {
  return externalizeQueryResult(executeRowQueryInternal(plan, cloneRowTables(tables, true)));
}

export function executeRowQueryInternal(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
  memory?: QueryMemoryContext,
): QueryResult {
  assertTailParametersBound(plan);
  plan = resolveStatementDatetimes(plan);
  plan = bindPendingSelectShapes(plan, wildcardRowColumns(tables));
  plan = mergeJoinColumns(plan, wildcardRowColumns(tables));
  plan = unifyPlanGroupedReferences(plan, wildcardRowColumns(tables));
  validateGrouping(plan);
  plan = expandSourceColumnAliases(plan, wildcardRowColumns(tables));
  plan = expandNaturalJoins(plan, wildcardRowColumns(tables));
  plan = expandQualifiedWildcards(plan, wildcardRowColumns(tables));
  const ties = withTiesPlan(plan);
  plan = ties.plan;
  plan = expandFtsColumns(plan, rowTableSearchableColumns(tables));
  const resolution = subqueryResolutionSteps(plan);
  for (const step of resolution.steps) {
    step.substitute(executeRowQueryInternal(step.block, tables, memory));
  }
  // Stats annotation writes into the plan; when resolution had nothing to clone, the plan is
  // still the caller's (possibly cached) object, and frozen statistics would survive into later
  // executions against different rows.
  plan =
    resolution.plan === plan && planContainsFts(plan, "bm25")
      ? clonePlanRoot(plan)
      : resolution.plan;
  tables = resolveDerivedRowTables(plan, tables, memory);
  plan = expandDistinctWildcard(plan, wildcardRowColumns(tables));
  annotateRowFtsStats(plan, tables);
  let contexts: RowContext[] = (tables.get(plan.base.table) ?? []).map((row) => ({
    [plan.base.alias]: row,
  }));
  for (const join of plan.joins)
    contexts = executeJoin(contexts, join, tables.get(join.table) ?? []);
  contexts = contexts.filter((context) =>
    plan.predicates.every((predicate) => evaluatePredicate(predicate, context)),
  );
  const grouped =
    plan.groupBy.length > 0 ||
    plan.having.length > 0 ||
    plan.select.some((item) => hasAggregate(item.expression));
  let rows: QueryRow[];
  if (grouped) {
    const groups = new Map<string, RowContext[]>();
    if (contexts.length === 0 && plan.groupBy.length === 0) groups.set("[]", []);
    for (const context of contexts) {
      const key = JSON.stringify(
        plan.groupBy.map((expression) => comparable(evaluate(expression, context))),
      );
      const group = groups.get(key) ?? [];
      group.push(context);
      groups.set(key, group);
    }
    rows = [];
    for (const group of groups.values()) {
      if (
        !plan.having.every(
          (predicate) =>
            evaluateBooleanExpression(
              {
                kind: "condition",
                operator: predicate.operator,
                left: predicate.left,
                right: predicate.right,
              },
              (nested) => evaluate(nested, group[0] ?? {}, group),
            ) === true,
        )
      ) {
        continue;
      }
      const row = project(plan.select, group[0] ?? {}, group);
      memory?.tally(rowQueryPayloadBytes(row), "Row query result");
      rows.push(row);
    }
  } else {
    rows = [];
    for (const context of contexts) {
      const row = project(plan.select, context);
      memory?.tally(rowQueryPayloadBytes(row), "Row query result");
      rows.push(row);
    }
  }
  if (plan.orderBy.length > 0) {
    // Only a wildcard select needs the source shapes: every other select resolves against its
    // own output aliases.
    const orderSources =
      plan.select[0]?.expression.kind === "wildcard"
        ? [plan.base, ...plan.joins].flatMap((source) => {
            const columns = rowTableColumnNames(tables.get(source.table) ?? []).filter(
              (name) => !isMinted(name),
            );
            return columns.length === 0 ? [] : [{ alias: source.alias, columns }];
          })
        : [];
    rows.sort(outputRowComparator(plan, orderSources));
  }
  if (plan.limit !== undefined || plan.offset !== undefined) {
    const start = plan.offset ?? 0;
    rows = rows.slice(start, plan.limit === undefined ? undefined : start + plan.limit);
  }
  const columns =
    plan.select[0]?.expression.kind === "wildcard"
      ? Object.keys(rows[0] ?? {})
      : plan.select.map((item) => item.alias);
  const schemas = new Map<string, SqlColumnSchema[]>(
    [...tables].map(([name, tableRows]) => {
      const names = [...new Set(tableRows.flatMap((row) => Object.keys(row)))];
      return [
        name,
        names.map((columnName) => {
          const value = tableRows.map((row) => row[columnName]).find((entry) => entry !== null);
          const type: SqlColumnType =
            value instanceof Date
              ? "datetime"
              : typeof value === "boolean"
                ? "boolean"
                : typeof value === "number"
                  ? "number"
                  : "string";
          return { name: columnName, type };
        }),
      ];
    }),
  );
  return ties.trim({ columns, columnDomains: inferResultColumnDomains(plan, schemas), rows });
}

/** Matches the vector executor's deliberately inexpensive modeled result-payload accounting. */
function rowQueryPayloadBytes(row: QueryRow): number {
  let total = 8;
  for (const key in row) {
    const value = row[key] ?? null;
    total +=
      value === null
        ? 1
        : typeof value === "boolean"
          ? 2
          : typeof value === "number" || value instanceof Date
            ? 9
            : 1 + value.length;
  }
  if (!Number.isSafeInteger(total) || total < 0) {
    throw new RangeError("Row query result payload exceeds the safe integer range");
  }
  return total;
}

/** One ORDER BY resolution source: an alias and the columns a wildcard select exposes from it. */
interface OrderSourceShape {
  readonly alias: string;
  readonly columns: readonly string[];
}

/**
 * Resolves one ORDER BY reference to the output column that carries its values, throwing when
 * nothing matches. Dropping an unresolved sort key silently would return rows in an arbitrary
 * order with no sign of the problem, which paging built on ORDER BY turns into skipped and
 * repeated rows.
 */
/**
 * The ORDER BY comparison the row executor sorts its output rows with: each term by its output
 * column, NULLs placed as the term says, values by SQL comparison. Equal rows compare 0, so a
 * stable sort keeps their input order.
 */
export function outputRowComparator(
  plan: CompiledQuery,
  sources: readonly OrderSourceShape[] = [],
): (left: QueryRow, right: QueryRow) => number {
  const sortColumns = plan.orderBy.map(({ expression, direction, nulls }) => ({
    outputName: orderOutputName(expression, plan.select, sources),
    direction,
    multiplier: direction === "desc" ? -1 : 1,
    nulls,
  }));
  return (left, right) => {
    for (const { outputName, direction, multiplier, nulls } of sortColumns) {
      const placed = nullOrder(left[outputName], right[outputName], nulls, direction);
      if (placed !== undefined && placed !== 0) return placed;
      const comparison = compareValues(left[outputName], right[outputName]);
      if (comparison !== 0) return comparison * multiplier;
    }
    return 0;
  };
}

export function orderOutputName(
  expression: Expression,
  select: readonly SelectItem[],
  sources: readonly OrderSourceShape[],
): string {
  const resolved = resolveOrderOutputName(expression, select, sources);
  if (resolved !== undefined) return resolved;
  const target = expression.kind === "column" ? `: ${expression.reference}` : "";
  throw new TypeError(`ORDER BY requires a selected column or output alias${target}`);
}

function resolveOrderOutputName(
  expression: Expression,
  select: readonly SelectItem[],
  sources: readonly OrderSourceShape[],
): string | undefined {
  if (expression.kind !== "column") return undefined;
  // A wildcard select names its outputs after the source columns: bare from one source, and
  // `alias.column` from several. A reference is rewritten into that naming rather than looked up
  // verbatim, so `SELECT * FROM people ORDER BY people.name` orders by the `name` output.
  if (select[0]?.expression.kind === "wildcard") {
    return wildcardOrderOutputName(expression.reference, sources);
  }
  const selected = select.find(
    (item) =>
      (item.expression.kind === "column" && item.expression.reference === expression.reference) ||
      (!expression.reference.includes(".") && item.alias === expression.reference),
  );
  return selected?.alias;
}

function wildcardOrderOutputName(
  reference: string,
  sources: readonly OrderSourceShape[],
): string | undefined {
  const prefixed = sources.length > 1;
  const separator = reference.indexOf(".");
  if (separator === -1) {
    // One source keeps the column's own name; unknown names are rejected by column resolution
    // before execution, so no shape lookup is needed here.
    if (!prefixed) return reference;
    const matches = sources.filter((source) => source.columns.includes(reference));
    const match = matches.length === 1 ? matches[0] : undefined;
    return match === undefined ? undefined : `${match.alias}.${reference}`;
  }
  const alias = reference.slice(0, separator);
  const column = reference.slice(separator + 1);
  const source = sources.find((candidate) => candidate.alias === alias);
  if (source === undefined) return undefined;
  // A source with no known columns is one whose shape the caller could not supply (a row table
  // with no rows), so only a column known to be absent is rejected.
  if (source.columns.length > 0 && !source.columns.includes(column)) return undefined;
  return prefixed ? `${alias}.${column}` : column;
}

/** Column names a row table exposes, as the union of its rows' keys. */
function rowTableColumnNames(rows: readonly DatabaseRow[]): string[] {
  const names = new Set<string>();
  for (const row of rows) for (const name of Object.keys(row)) names.add(name);
  return [...names];
}

function executeJoin(contexts: RowContext[], join: JoinPlan, rows: DatabaseRow[]): RowContext[] {
  if (join.on !== undefined) {
    const condition = join.on;
    const joined: RowContext[] = [];
    for (const context of contexts) {
      let matched = false;
      for (const row of rows) {
        const candidate = { ...context, [join.alias]: row };
        if (
          evaluateBooleanExpression(condition, (nested) => evaluate(nested, candidate)) === true
        ) {
          matched = true;
          if (join.kind !== "anti") joined.push(join.kind === "semi" ? context : candidate);
          if (join.kind === "semi" || join.kind === "anti") break;
        }
      }
      if (!matched && (join.kind === "left" || join.kind === "anti")) {
        joined.push(join.kind === "anti" ? context : { ...context, [join.alias]: undefined });
      }
    }
    return joined;
  }
  const leftAliases = expressionAliases(join.left);
  const rightAliases = expressionAliases(join.right);
  const rightExpression = rightAliases.has(join.alias) ? join.right : join.left;
  const leftExpression = rightExpression === join.right ? join.left : join.right;
  if (
    !expressionAliases(rightExpression).has(join.alias) ||
    leftAliases.has(join.alias) === rightAliases.has(join.alias)
  ) {
    throw new TypeError(`JOIN condition must reference the new alias ${join.alias} on one side`);
  }
  const index = new Map<unknown, DatabaseRow[]>();
  for (const row of rows) {
    const key = comparable(evaluate(rightExpression, { [join.alias]: row }));
    if (!isSqlJoinKey(key)) continue;
    const matches = index.get(key) ?? [];
    matches.push(row);
    index.set(key, matches);
  }
  const joined: RowContext[] = [];
  for (const context of contexts) {
    const leftKey = comparable(evaluate(leftExpression, context));
    const matches = isSqlJoinKey(leftKey) ? (index.get(leftKey) ?? []) : [];
    if (matches.length === 0 && (join.kind === "left" || join.kind === "anti")) {
      joined.push(join.kind === "anti" ? context : { ...context, [join.alias]: undefined });
    } else if (matches.length > 0 && join.kind === "semi") {
      joined.push(context);
    } else if (join.kind !== "anti") {
      for (const row of matches) joined.push({ ...context, [join.alias]: row });
    }
  }
  return joined;
}

function isSqlJoinKey(value: unknown): boolean {
  return (
    value !== null && value !== undefined && !(typeof value === "number" && Number.isNaN(value))
  );
}

function project(
  select: readonly SelectItem[],
  context: RowContext,
  group?: RowContext[],
): QueryRow {
  if (select[0]?.expression.kind === "wildcard") {
    const aliases = Object.keys(context).filter((alias) =>
      Object.keys(context[alias] ?? {}).some((name) => !isMinted(name)),
    );
    return Object.fromEntries(
      aliases.flatMap((alias) =>
        Object.entries(context[alias] ?? {})
          .filter(([name]) => !isMinted(name))
          .map(([name, value]) => [aliases.length === 1 ? name : `${alias}.${name}`, value]),
      ),
    );
  }
  return Object.fromEntries(
    select.map((item) => [item.alias, asQueryValue(evaluate(item.expression, context, group))]),
  );
}

function evaluate(expression: Expression, context: RowContext, group?: RowContext[]): unknown {
  switch (expression.kind) {
    case "literal":
      return typeof expression.value === "string" && expression.internalSqlValue !== true
        ? protectedSqlTextValue(expression.value)
        : expression.value;
    case "parameter":
      throw new TypeError(
        `Placeholder $${String(expression.index + 1)} is unbound; pass parameters when executing`,
      );
    case "wildcard":
      return 1;
    case "subquery":
      throw new TypeError("Subqueries are only supported in WHERE, HAVING, SELECT, and IN");
    case "list":
      throw new TypeError("Value lists are only supported with IN");
    case "window":
      throw new TypeError("Window functions are only allowed in the select list");
    case "column":
      return resolveColumn(context, expression.reference);
    case "condition":
    case "logical":
    case "not":
      return evaluateBooleanExpression(expression, (nested) => evaluate(nested, context, group));
    case "exists":
      throw new TypeError("EXISTS subqueries must be resolved before evaluation");
    case "fts": {
      if (expression.columns === "*") {
        throw new TypeError("Full-text search columns must be expanded before evaluation");
      }
      const values = expression.columns.map((column) => evaluate(column, context, group));
      if (expression.op === "match") {
        return ftsMatchTruth(cachedQueryTerms(expression.query), values);
      }
      const stats = expression.stats;
      if (stats === undefined) {
        throw new TypeError("BM25 corpus statistics are missing from the plan");
      }
      return ftsBm25Row(cachedQueryTerms(expression.query), values, stats);
    }
    case "case": {
      for (const branch of expression.branches) {
        const matched = evaluateBooleanExpression(branch.when, (nested) =>
          evaluate(nested, context, group),
        );
        if (matched === true) return evaluate(branch.then, context, group);
      }
      return expression.otherwise === undefined
        ? null
        : evaluate(expression.otherwise, context, group);
    }
    case "binary": {
      const left = evaluate(expression.left, context, group);
      const right = evaluate(expression.right, context, group);
      if (left === null || left === undefined || right === null || right === undefined) return null;
      if (expression.operator === "||") return concatenatedSqlValue(left, right);
      // An untyped string constant beside a number is a number, as PostgreSQL types `'5' + 1`;
      // read before the integer check, so `'7' / 2` truncates as its typing says.
      const leftValue =
        typeof left === "string" && typeof right === "number" && !isSqlDomainValue(left)
          ? expression.integer === true
            ? castSqlValue(left, "number-integer")
            : readUntypedText("number", left)
          : left;
      const rightValue =
        typeof right === "string" && typeof left === "number" && !isSqlDomainValue(right)
          ? expression.integer === true
            ? castSqlValue(right, "number-integer")
            : readUntypedText("number", right)
          : right;
      if (typeof leftValue !== "number" || typeof rightValue !== "number") {
        const temporal = datetimeArithmeticValue(expression.operator, leftValue, rightValue);
        if (temporal !== undefined) return temporal;
      } else if (expression.integer === true && expression.operator === "/") {
        return integerQuotient(leftValue, rightValue);
      }
      const exact = exactNumericBinary(expression.operator, leftValue, rightValue);
      if (exact !== undefined) return exact;
      const a = numeric(leftValue);
      const b = numeric(rightValue);
      if (expression.operator === "+") return expression.integer ? checkedInteger(a + b) : a + b;
      if (expression.operator === "-") return expression.integer ? checkedInteger(a - b) : a - b;
      if (expression.operator === "*") return expression.integer ? checkedInteger(a * b) : a * b;
      // Division and remainder by zero are NULL, matching SQLite, not Infinity/NaN.
      if (b === 0) return null;
      return expression.operator === "%" ? computedNumber(a % b) : a / b;
    }
    case "call": {
      if (aggregateNames.has(expression.name as AggregateName)) {
        if (group === undefined)
          throw new TypeError(`${expression.name} requires grouped execution`);
        const argument = expression.arguments[0] ?? { kind: "wildcard" as const };
        if (expression.name === "MINNOW_SINGLE_VALUE") {
          if (group.length > 1) {
            throw new TypeError(`A scalar subquery returned ${String(group.length)} rows`);
          }
          const row = group[0];
          return row === undefined ? null : evaluate(argument, row);
        }
        if (expression.name === "STRING_AGG") {
          const delimiter = expression.arguments[1];
          if (delimiter === undefined) throw new TypeError("STRING_AGG requires a delimiter");
          let members = group.flatMap((row) => {
            const value = evaluate(argument, row);
            if (value === null || value === undefined) return [];
            if (typeof value !== "string") {
              throw new TypeError("STRING_AGG value must be a string");
            }
            const separator = evaluate(delimiter, row);
            if (separator !== null && separator !== undefined && typeof separator !== "string") {
              throw new TypeError("STRING_AGG delimiter must be a string");
            }
            return [
              {
                value,
                delimiter: separator ?? "",
                order: (expression.aggregateOrderBy ?? []).map((item) =>
                  evaluate(item.expression, row),
                ),
              },
            ];
          });
          if (expression.distinct === true) {
            const seen = new Set<string>();
            members = members.filter((member) => {
              const key = JSON.stringify([member.value, member.delimiter]);
              if (seen.has(key)) return false;
              seen.add(key);
              return true;
            });
          }
          if ((expression.aggregateOrderBy?.length ?? 0) > 0) {
            const orderBy = expression.aggregateOrderBy ?? [];
            members.sort((left, right) => compareAggregateOrder(orderBy, left.order, right.order));
          }
          if (members.length === 0) return null;
          return protectedSqlTextValue(
            members
              .map((member, index) =>
                index === 0
                  ? String(externalSqlDomainValue(member.value))
                  : String(externalSqlDomainValue(member.delimiter)) +
                    String(externalSqlDomainValue(member.value)),
              )
              .join(""),
          );
        }
        if (expression.name === "JSON_ARRAYAGG") {
          let members = group.map((row) => ({
            value: argument.kind === "wildcard" ? 1 : evaluate(argument, row),
            order: (expression.aggregateOrderBy ?? []).map((item) =>
              evaluate(item.expression, row),
            ),
          }));
          if (expression.distinct === true) {
            const seen = new Set<unknown>();
            members = members.filter(({ value }) => {
              const key = value instanceof Date ? ` d${String(dateMilliseconds(value))}` : value;
              if (seen.has(key)) return false;
              seen.add(key);
              return true;
            });
          }
          if ((expression.aggregateOrderBy?.length ?? 0) > 0) {
            const orderBy = expression.aggregateOrderBy ?? [];
            members.sort((left, right) => compareAggregateOrder(orderBy, left.order, right.order));
          }
          return members.length === 0
            ? null
            : jsonConstructor(
                "JSON_ARRAY",
                members.map(({ value }) => value),
              );
        }
        if (
          expression.name === "PERCENTILE_CONT" ||
          expression.name === "PERCENTILE_DISC" ||
          expression.name === "MODE"
        ) {
          const fraction = expression.arguments[1];
          return orderedSetAggregateValue(
            expression.name,
            group
              .map((row) => evaluate(argument, row))
              .filter((value) => value !== null && value !== undefined),
            expression.aggregateOrderBy?.[0]?.direction === "desc",
            fraction === undefined ? undefined : evaluate(fraction, context, group),
          );
        }
        let values =
          argument.kind === "wildcard"
            ? group.map(() => 1)
            : group.map((row) => evaluate(argument, row));
        values = values.filter((value) => value !== null && value !== undefined);
        if (expression.distinct === true) {
          const seen = new Set<unknown>();
          values = values.filter((value) => {
            const key = value instanceof Date ? ` d${String(dateMilliseconds(value))}` : value;
            if (seen.has(key)) return false;
            seen.add(key);
            return true;
          });
        }
        if (expression.name === "COUNT") return values.length;
        if (expression.name === "SUM")
          return values.length === 0
            ? null
            : sumNumericValues(values, expression.integerArgument === true);
        if (expression.name === "AVG")
          return values.length === 0
            ? null
            : (() => {
                const sum = sumNumericValues(values, expression.integerArgument === true);
                return (
                  exactNumericBinary("/", sum, values.length, expression.avgArgumentScale) ??
                  numeric(sum) / values.length
                );
              })();
        if (expression.name === "MIN")
          return values.reduce<unknown>(
            (best, value) => (best === undefined || compareValues(value, best) < 0 ? value : best),
            undefined,
          );
        return values.reduce<unknown>(
          (best, value) => (best === undefined || compareValues(value, best) > 0 ? value : best),
          undefined,
        );
      }
      if (expression.name === "COALESCE") {
        for (const argument of expression.arguments) {
          const candidate = evaluate(argument, context, group);
          if (candidate !== null && candidate !== undefined) return candidate;
        }
        return null;
      }
      if (isScalarFunctionName(expression.name)) {
        return scalarFunctionValue(
          expression.name,
          expression.arguments.map((argument) => evaluate(argument, context, group)),
          expression.argumentDisplayScales,
        );
      }
      throw new TypeError(`${expression.name} requires grouped execution`);
    }
  }
}

function evaluatePredicate(predicate: Predicate, context: RowContext): boolean {
  if (predicate.operator === "IS TRUE") {
    return (
      evaluateBooleanExpression(predicate.left, (nested) => evaluate(nested, context)) === true
    );
  }
  if (
    predicate.operator === "LIKE" ||
    predicate.operator === "NOT LIKE" ||
    predicate.operator === "ILIKE" ||
    predicate.operator === "NOT ILIKE" ||
    predicate.operator === "SIMILAR TO" ||
    predicate.operator === "NOT SIMILAR TO"
  ) {
    return (
      evaluateBooleanExpression(
        {
          kind: "condition",
          operator: predicate.operator,
          left: predicate.left,
          right: predicate.right,
          ...(predicate.escape === undefined ? {} : { escape: predicate.escape }),
        },
        (nested) => evaluate(nested, context),
      ) === true
    );
  }
  if (predicate.operator === "IN" || predicate.operator === "NOT IN") {
    if (predicate.right.kind !== "list") throw new TypeError("IN requires a value list");
    if (predicate.right.items.length === 0) return predicate.operator === "NOT IN";
    const membership = cachedListMembership(predicate.right, predicate.right.items);
    if (membership !== null) {
      const value = evaluate(predicate.left, context);
      if (value === null || value === undefined) return false;
      if (membership.set.has(comparable(value))) return predicate.operator === "IN";
      // A typed value beside text members reads them in its own type (`id IN ('1', '2')`),
      // which the hashed set cannot see; the per-item path coerces as comparisons do.
      if (typeof value !== "string" && membership.hasText) {
        return inListHolds(
          predicate.operator,
          value,
          predicate.right.items.map((item) => evaluate(item, context)),
        );
      }
      return predicate.operator === "NOT IN" && !membership.hasNull;
    }
    return inListHolds(
      predicate.operator,
      evaluate(predicate.left, context),
      predicate.right.items.map((item) => evaluate(item, context)),
    );
  }
  {
    const quantified = parseQuantified(predicate.operator);
    if (quantified !== undefined) {
      const members = quantifiedMembers(predicate.right, (item) => evaluate(item, context));
      return (
        members !== null &&
        quantifiedComparison(
          quantified.comparison,
          quantified.quantifier,
          evaluate(predicate.left, context),
          members,
        ) === true
      );
    }
  }
  return comparisonHolds(
    predicate.operator,
    evaluate(predicate.left, context),
    evaluate(predicate.right, context),
  );
}

/**
 * SQL membership semantics: a NULL probe never matches, and NOT IN cannot be satisfied when the
 * list contains NULL because the comparison is unknown rather than false.
 */
function inListHolds(
  operator: "IN" | "NOT IN",
  value: unknown,
  items: readonly unknown[],
): boolean {
  if (items.length === 0) return operator === "NOT IN";
  if (value === null || value === undefined) return false;
  let hasNull = false;
  for (const item of items) {
    if (item === null || item === undefined) {
      hasNull = true;
      continue;
    }
    const member =
      typeof item === "string" && typeof value !== "string" ? coercedComparable(item, value) : item;
    if (comparable(value) === comparable(member)) return operator === "IN";
  }
  return operator === "NOT IN" && !hasNull;
}

interface ListMembership {
  set: ReadonlySet<unknown>;
  hasNull: boolean;
  /** Whether any member is text, which a typed left value may read in its own type. */
  hasText: boolean;
}

const listMembershipCache = new WeakMap<object, ListMembership | null>();

/**
 * IN lists produced by subquery materialization can hold many thousands of literals, and
 * probing them per row makes membership quadratic. A list whose items are all literals
 * gets one hash set of comparable values (plus a null flag), cached weakly on the list
 * node so repeated executions of a prepared plan reuse it. Lists with non-literal items
 * return null and take the general per-row path.
 */
export function cachedListMembership(
  node: object,
  items: ReadonlyArray<{ kind: string }>,
): ListMembership | null {
  let cached = listMembershipCache.get(node);
  if (cached === undefined) {
    if (items.every((item) => item.kind === "literal")) {
      const set = new Set<unknown>();
      let hasNull = false;
      let hasText = false;
      for (const item of items as ReadonlyArray<{ kind: "literal"; value: unknown }>) {
        if (item.value === null || item.value === undefined) hasNull = true;
        else {
          if (typeof item.value === "string") hasText = true;
          set.add(comparable(item.value));
        }
      }
      cached = { set, hasNull, hasText };
    } else {
      cached = null;
    }
    listMembershipCache.set(node, cached);
  }
  return cached;
}

const extractFields: ReadonlySet<string> = new Set([
  "year",
  "quarter",
  "month",
  "week",
  "day",
  "hour",
  "minute",
  "second",
  "epoch",
  "dow",
  "doy",
  "isodow",
  "isoyear",
  "decade",
  "century",
  "millennium",
  "milliseconds",
  "microseconds",
]);

/**
 * EXTRACT(field FROM datetime), in UTC. `week` is the ISO 8601 week number and `dow` counts
 * 0 = Sunday through 6 = Saturday, both matching PostgreSQL; `epoch` is fractional seconds.
 */
function extractDatePart(field: string, value: unknown): number | null {
  const normalized = field.toLowerCase();
  if (!extractFields.has(normalized)) {
    throw new TypeError(`Unsupported EXTRACT field: ${field}`);
  }
  if (value === null || value === undefined) return null;
  const domainPart = temporalDomainPart(normalized, value);
  if (domainPart !== undefined) return domainPart;
  let milliseconds: number;
  if (value instanceof Date) milliseconds = dateMilliseconds(value);
  else {
    // A DATE value is a midnight instant for every field; other text is not a datetime.
    const external = isDateDomainValue(value) ? externalSqlDomainValue(value) : undefined;
    if (typeof external !== "string") throw new TypeError("EXTRACT requires a datetime value");
    milliseconds = Date.parse(`${external}T00:00:00.000Z`);
  }
  if (!Number.isFinite(milliseconds)) return Number.NaN;
  if (normalized === "epoch") return milliseconds / 1000;
  // Time-of-day fields are modular arithmetic on the epoch value; calendar fields come from the
  // civil-date conversion of the day count. No Date is allocated on this path.
  const day = 86_400_000;
  const days = epochDays(milliseconds);
  const timeOfDay = milliseconds - days * day;
  switch (normalized) {
    case "hour":
      return Math.floor(timeOfDay / 3_600_000);
    case "minute":
      return Math.floor(timeOfDay / 60_000) % 60;
    case "second":
      return (timeOfDay % 60_000) / 1000;
    case "milliseconds":
      return timeOfDay % 60_000;
    case "microseconds":
      return (timeOfDay % 60_000) * 1000;
    case "dow":
      return (((days + 4) % 7) + 7) % 7;
    case "isodow": {
      const dow = (((days + 4) % 7) + 7) % 7;
      return dow === 0 ? 7 : dow;
    }
    default:
      break;
  }
  const [year, month, dayOfMonth] = civilFromDays(days);
  switch (normalized) {
    case "year":
      return year;
    case "month":
      return month + 1;
    case "day":
      return dayOfMonth;
    case "quarter":
      return Math.floor(month / 3) + 1;
    case "doy":
      return days - daysFromCivil(year, 0, 1) + 1;
    case "decade":
      return Math.floor(year / 10);
    case "century":
      return Math.ceil(year / 100);
    case "millennium":
      return Math.ceil(year / 1000);
    default: {
      // ISO week and ISO year: the Thursday of this week decides both.
      const dow = (((days + 4) % 7) + 7) % 7;
      const thursday = days + 4 - (dow || 7);
      const [isoYear] = civilFromDays(thursday);
      if (normalized === "isoyear") return isoYear;
      const yearStart = daysFromCivil(isoYear, 0, 1);
      return Math.ceil((thursday - yearStart + 1) / 7);
    }
  }
}

/**
 * Shared bounded LIKE matcher. Compilation and the common literal prefix/suffix/containment
 * fast paths are cached in sql-semantics; complex wildcard shapes have deterministic work caps.
 */
export function likeMatches(
  pattern: string,
  value: string,
  caseInsensitive = false,
  escape?: string,
): boolean {
  return compileLikePattern(pattern, caseInsensitive, escape).test(value);
}

/**
 * `left op ANY(array)` / `left op ALL(array)` over an array operand. An ARRAY constructor's
 * members are known at compile time, so `= ANY` is an IN list and `<> ALL` a NOT IN list —
 * PostgreSQL defines them as the same test — and any other comparison keeps its quantifier
 * over the member list. Any other operand stays quantified over a value: a placeholder becomes
 * a member list at bind time, and an array-valued expression is read when it evaluates.
 */
function quantifiedArrayCondition(
  operator: ComparisonOperator,
  all: boolean,
  left: Expression,
  array: Expression,
): Expression {
  if (array.kind === "call" && array.name === "MINNOW_ARRAY_CAST") {
    // `ARRAY[1, 2]::int[]` over constants stays a list, each member cast, so it can use an index.
    const [operand, element] = array.arguments;
    if (
      element !== undefined &&
      operand?.kind === "call" &&
      operand.name === "ARRAY" &&
      operand.arguments.length > 0 &&
      operand.arguments.every(({ kind }) => kind === "literal" || kind === "parameter")
    )
      return quantifiedArrayCondition(operator, all, left, {
        ...operand,
        arguments: operand.arguments.map((member) => ({
          kind: "call",
          name: "CAST",
          arguments: [member, element],
        })),
      });
  }
  if (array.kind === "call" && array.name === "ARRAY") {
    const right: Expression = { kind: "list", items: array.arguments };
    // next/'s lowering keeps PostgreSQL's ARRAY typing for the list (a side table, json-call-sources.ts).
    if (recordDeclaredTypes) rememberRewrite(2 /* array */, right);
    if (operator === "=" && !all) return { kind: "condition", operator: "IN", left, right };
    if ((operator === "<>" || operator === "!=") && all) {
      return { kind: "condition", operator: "NOT IN", left, right };
    }
    return { kind: "condition", operator: `${operator} ${all ? "ALL" : "ANY"}`, left, right };
  }
  if (array.kind === "subquery" || array.kind === "list" || array.kind === "wildcard") {
    throw new TypeError("ANY/ALL take a subquery or an array");
  }
  return { kind: "condition", operator: `${operator} ${all ? "ALL" : "ANY"}`, left, right: array };
}

/** Whether an expression is typed INTERVAL where it is written: a literal or an explicit cast. */
function intervalTyped(expression: Expression): boolean {
  if (expression.kind === "literal") return expression.sqlDomain?.kind === "interval";
  return (
    expression.kind === "call" &&
    expression.name === "CAST" &&
    expression.arguments[1]?.kind === "literal" &&
    expression.arguments[1].value === "interval"
  );
}

/** Whether an expression is a date or timestamp where it is written. */
function datetimeTyped(expression: Expression): boolean {
  if (expression.kind === "literal") {
    return expression.value instanceof Date || expression.sqlDomain?.kind === "date";
  }
  if (expression.kind !== "call") return false;
  if (expression.name === "CAST") {
    const target = expression.arguments[1];
    return target?.kind === "literal" && (target.value === "datetime" || target.value === "date");
  }
  return (
    expression.name === "CURRENT_TIMESTAMP" ||
    expression.name === "CURRENT_DATE" ||
    expression.name === "DATE_TRUNC" ||
    expression.name === "DATE_ADD" ||
    expression.name === "TO_TIMESTAMP" ||
    expression.name === "MAKE_TIMESTAMP"
  );
}

/** The hidden columns a GENERATE_SERIES recursion carries its bounds in, beside the value. */
const seriesStop = (): string => mint("series stop");
const seriesStep = (): string => mint("series step");

/**
 * GENERATE_SERIES(start, stop[, step]) in FROM. The rows come from a recursive CTE — start, then
 * the previous value plus the step while it stays within stop — so every pass that understands a
 * recursive source (binding, the statement clock, catalog typing, optimization, both executors)
 * understands this one. The CTE carries stop and step as two hidden columns beside the value, and
 * a derived block projects the value alone. Because the arguments live only in the base block,
 * an executor that sees the `series` mark can run that block once and produce every row in one
 * loop instead of one step-block execution per row. Integer series step by 1 by default; a
 * timestamp series takes an INTERVAL step, applied cumulatively as PostgreSQL does, so a month
 * step from 31 January runs 28 February, 28 March.
 */
/** Column-free datetime kind for native GENERATE_SERIES bounds (no catalog or sql-domains). */
function nativeSeriesDatetimeKind(expression: Expression): DatetimeTypeKind | undefined {
  const unify = (values: readonly Expression[]): DatetimeTypeKind | undefined => {
    let resolved: DatetimeTypeKind | undefined;
    let typed = false;
    for (const value of values) {
      if (value.kind === "parameter" || (value.kind === "literal" && value.value === null)) {
        continue;
      }
      const next = nativeSeriesDatetimeKind(value);
      if (next === undefined) return undefined;
      resolved = typed ? unifiedDatetimeKind(resolved, next) : next;
      if (resolved === undefined) return undefined;
      typed = true;
    }
    return resolved;
  };
  switch (expression.kind) {
    case "literal": {
      if (expression.timestamp === true) return expression.zoned === true ? undefined : "local";
      const domain = expression.sqlDomain?.kind;
      return domain === "date" || domain === "interval" ? domain : undefined;
    }
    case "binary": {
      const { operator } = expression;
      if (operator === "*" || operator === "/") {
        const left = nativeSeriesDatetimeKind(expression.left);
        return left === "interval" ||
          (operator === "*" && nativeSeriesDatetimeKind(expression.right) === "interval")
          ? "interval"
          : undefined;
      }
      if (operator !== "+" && operator !== "-") return undefined;
      const left = nativeSeriesDatetimeKind(expression.left);
      const untypedRight = untypedOperand(expression.right);
      const right = untypedRight ? undefined : nativeSeriesDatetimeKind(expression.right);
      if (operator === "-") {
        if (left === "date") {
          if (right === "date" || untypedRight) return undefined;
          return right === "interval" ? "local" : right === "local" ? "interval" : "date";
        }
        if (left === "local") {
          return right === "local" || right === "date" || untypedRight ? "interval" : "local";
        }
        return left === "interval" && right === "interval" ? "interval" : undefined;
      }
      if (left === "date" || right === "date") {
        const other = left === "date" ? right : left;
        if (other === "interval") return "local";
        if (other === "date" || other === "local") return undefined;
        return "date";
      }
      if (left === "local" || right === "local") return "local";
      return left === "interval" && right === "interval" ? "interval" : undefined;
    }
    case "call": {
      const { name, arguments: args } = expression;
      const first = args[0];
      switch (name) {
        case "CAST": {
          const target = args[1];
          if (target?.kind !== "literal") return undefined;
          if (target.value === "date") return "date";
          if (target.value === "interval") return "interval";
          return target.value === "datetime" && target.timestamp === true ? "local" : undefined;
        }
        case "MAKE_TIMESTAMP":
          return "local";
        case "CURRENT_DATE":
          return "date";
        case "DATE_TRUNC":
          return args[1] !== undefined && nativeSeriesDatetimeKind(args[1]) === "local"
            ? "local"
            : undefined;
        case "DATE_ADD": {
          const base = first === undefined ? undefined : nativeSeriesDatetimeKind(first);
          return base === "local" || base === "date" ? "local" : undefined;
        }
        case "NULLIF":
        case "MINNOW_SINGLE_VALUE":
          return first === undefined ? undefined : nativeSeriesDatetimeKind(first);
        case "COALESCE":
        case "GREATEST":
        case "LEAST":
          return unify(args);
        default: {
          const simple = simpleScalarFunctionMeta.get(name);
          if (simple?.returns === "date" || simple?.returns === "interval") return simple.returns;
          if (simple?.returns === "argument")
            return first === undefined ? undefined : nativeSeriesDatetimeKind(first);
          return undefined;
        }
      }
    }
    case "case":
      return unify([
        ...expression.branches.map((branch) => branch.then),
        ...(expression.otherwise === undefined ? [] : [expression.otherwise]),
      ]);
    default:
      return undefined;
  }
}

/** A reference to a column by its name alone, which may hold a dot. */
function columnNamed(name: string): Expression {
  const expression: Expression = { kind: "column", reference: name };
  if (name.includes(".")) rememberIdentifierSource(expression, [name], [true]);
  return expression;
}

/** The name of a column that is written without its source. */
function bareName(expression: Expression): string | undefined {
  if (expression.kind !== "column") return undefined;
  const parts = identifierSource(expression)?.parts;
  if (parts !== undefined) return parts.length === 1 ? parts[0] : undefined;
  return expression.reference.includes(".") ? undefined : expression.reference;
}

function generateSeriesSource(
  args: readonly Expression[],
  alias: string,
  column: string,
  nextSequence: () => number,
  legacy?: LegacyParseHooks,
): TableSource {
  const [start, stop, given] = args;
  if (start === undefined || stop === undefined || args.length > 3) {
    throw new TypeError("GENERATE_SERIES takes a start, a stop, and an optional step");
  }
  if (
    args.some(
      (argument) =>
        argument.kind === "wildcard" ||
        argument.kind === "list" ||
        expressionColumns(argument).length > 0 ||
        hasAggregate(argument) ||
        containsWindow(argument),
    )
  ) {
    throw new TypeError("GENERATE_SERIES arguments cannot refer to table rows");
  }
  const timestamps = given !== undefined && intervalTyped(given);
  if (!timestamps && (datetimeTyped(start) || datetimeTyped(stop))) {
    throw new TypeError("GENERATE_SERIES over timestamps takes an INTERVAL step");
  }
  for (const argument of timestamps ? [] : args) {
    if (
      argument.kind === "literal" &&
      (argument.decimal === true ||
        (typeof argument.value === "number" && !Number.isSafeInteger(argument.value)) ||
        argument.sqlDomain !== undefined)
    ) {
      throw new TypeError("GENERATE_SERIES takes integer or timestamp arguments");
    }
  }
  const step: Expression = given ?? { kind: "literal", value: 1 };
  if (!recordDeclaredTypes && legacy?.seriesStepIsZero(step) === true)
    throw new TypeError("GENERATE_SERIES step size cannot equal zero");
  // PostgreSQL's timestamp series returns `timestamp` when both bounds are timestamps without
  // time zone, and `timestamp with time zone` otherwise; only the text of a value shows which.
  const boundKind = legacy !== undefined ? legacy.datetimeTypeKind : nativeSeriesDatetimeKind;
  const local = timestamps && unifiedDatetimeKind(boundKind(start), boundKind(stop)) === "local";
  const typed = (expression: Expression): Expression =>
    timestamps
      ? {
          kind: "call",
          name: "CAST",
          arguments: [
            expression,
            local
              ? { kind: "literal", value: "datetime", timestamp: true }
              : { kind: "literal", value: "datetime" },
          ],
        }
      : expression;
  const zero: Expression = timestamps
    ? {
        kind: "literal",
        value: tagDomainLiteral("interval", "[0,0,0]"),
        internalSqlValue: true,
        sqlDomain: { kind: "interval" },
      }
    : { kind: "literal", value: 0 };
  // (step > 0 AND value <= stop) OR (step < 0 AND value >= stop): a NULL argument, or a step
  // pointing away from stop, admits nothing.
  const within = (value: Expression, last: Expression, by: Expression): Predicate => ({
    left: {
      kind: "logical",
      operator: "or",
      left: {
        kind: "logical",
        operator: "and",
        left: { kind: "condition", operator: ">", left: by, right: zero },
        right: { kind: "condition", operator: "<=", left: value, right: last },
      },
      right: {
        kind: "logical",
        operator: "and",
        left: { kind: "condition", operator: "<", left: by, right: zero },
        right: { kind: "condition", operator: ">=", left: value, right: last },
      },
    },
    operator: "IS TRUE",
    right: { kind: "literal", value: true },
  });
  const sequence = nextSequence();
  const reference = mint("series work table", sequence);
  const first = typed(start);
  const last = typed(stop);
  const carriedStop: Expression = { kind: "column", reference: seriesStop() };
  const carriedStep: Expression = { kind: "column", reference: seriesStep() };
  // With its source: alone, the name could mean a column of a query around the series.
  const current: Expression = { kind: "column", reference: `${reference}.${column}` };
  rememberIdentifierSource(current, [reference, column], [true, true]);
  const next: Expression = {
    kind: "binary",
    operator: "+",
    left: current,
    right: carriedStep,
  };
  const block = (
    sql: string,
    source: TableSource,
    values: readonly [Expression, Expression, Expression],
  ): CompiledQuery => ({
    sql,
    base: source,
    joins: [],
    select: [
      { expression: values[0], alias: column },
      { expression: values[1], alias: seriesStop() },
      { expression: values[2], alias: seriesStep() },
    ],
    predicates: [within(values[0], values[1], values[2])],
    groupBy: [],
    having: [],
    orderBy: [],
  });
  const recursive: TableSource = {
    table: mint("series source", sequence),
    alias: mint("series alias"),
    recursive: {
      reference,
      base: block("(generate_series)", noFromSource(), [first, last, step]),
      step: block(
        "(generate_series step)",
        {
          table: reference,
          alias: reference,
          ...(recordDeclaredTypes ? { workTable: true as const } : {}),
        },
        [next, carriedStop, carriedStep],
      ),
      all: true,
      series: timestamps ? "timestamp" : "integer",
    },
  };
  if (recordDeclaredTypes && recursive.recursive !== undefined)
    rememberSeriesArgumentCount(recursive.recursive, args.length);
  return derivedTableSource(
    {
      sql: "(generate_series)",
      base: recursive,
      joins: [],
      select: [{ expression: columnNamed(column), alias: column }],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    },
    alias,
    nextSequence,
  );
}

/** A step written or bound as a constant zero, which PostgreSQL refuses. */
function seriesStepIsZero(step: Expression): boolean {
  const value =
    step.kind === "literal"
      ? step.value
      : step.kind === "call" && step.name === "CAST" && step.arguments[0]?.kind === "literal"
        ? step.arguments[0].value
        : undefined;
  if (value === 0) return true;
  const parts = intervalDomainParts(value);
  return parts?.every((part) => part === 0) === true;
}

/**
 * Every row of a GENERATE_SERIES recursion from its base row — the evaluated start, stop, and
 * step — produced in one loop: the same rows the step block reaches one execution at a time.
 * No base row (a NULL argument or an empty range) is no rows.
 */
export function generateSeriesRows(
  kind: NonNullable<RecursiveCte["series"]>,
  base: readonly QueryRow[],
  columns: readonly string[],
): QueryRow[] {
  const first = base[0];
  const [column, stopColumn, stepColumn] = columns;
  if (
    base.length > 1 ||
    columns.length !== 3 ||
    column === undefined ||
    stopColumn === undefined ||
    stepColumn === undefined
  ) {
    throw new Error("GENERATE_SERIES base row is malformed");
  }
  if (first === undefined) return [];
  const start = first[column] ?? null;
  const stop = first[stopColumn] ?? null;
  const step = first[stepColumn] ?? null;
  const rows: QueryRow[] = [];
  const push = (value: QueryValue): void => {
    if (rows.length >= MAX_RECURSIVE_ROWS) {
      throw new RangeError(`GENERATE_SERIES exceeded ${String(MAX_RECURSIVE_ROWS)} rows`);
    }
    rows.push({ [column]: value, [stopColumn]: stop, [stepColumn]: step });
  };
  if (kind === "timestamp") {
    if (
      !(start instanceof Date) ||
      !(stop instanceof Date) ||
      intervalDomainParts(step) === undefined
    ) {
      throw new TypeError("GENERATE_SERIES over timestamps takes timestamps and an INTERVAL step");
    }
    const direction = intervalDomainCompare(step, intervalDomainFromParts(0, 0, 0)) ?? 0;
    const end = dateMilliseconds(stop);
    let current: Date = start;
    while (direction > 0 ? dateMilliseconds(current) <= end : dateMilliseconds(current) >= end) {
      push(current);
      current = datetimeArithmeticValue("+", current, step) as Date;
    }
    return rows;
  }
  if (typeof start !== "number" || typeof stop !== "number" || typeof step !== "number") {
    throw new TypeError("GENERATE_SERIES takes integer or timestamp arguments");
  }
  for (let value = start; step > 0 ? value <= stop : value >= stop; value += step) push(value);
  return rows;
}

/**
 * The final value of an ordered-set aggregate over one group's non-NULL inputs, shared by both
 * executors. The inputs are sorted in the WITHIN GROUP direction, then:
 * PERCENTILE_CONT interpolates linearly between the two inputs around position f × (n − 1);
 * PERCENTILE_DISC returns the first input whose position reaches f × n; MODE returns the most
 * frequent input, a tie going to the one that sorts first. Empty input is NULL, as is a NULL
 * fraction; a fraction outside [0, 1] is an error, as in PostgreSQL.
 */
export function orderedSetAggregateValue(
  name: "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE",
  values: readonly unknown[],
  descending: boolean,
  fraction: unknown,
): unknown {
  let percentile = 0;
  if (name !== "MODE") {
    if (fraction === null || fraction === undefined) return null;
    const read = isExactNumeric(fraction) ? Number(externalSqlDomainValue(fraction)) : fraction;
    if (typeof read !== "number") throw new TypeError(`${name} takes a numeric fraction`);
    if (!(read >= 0 && read <= 1)) {
      throw new RangeError(`percentile value ${String(read)} is not between 0 and 1`);
    }
    percentile = read;
  }
  if (values.length === 0) return null;
  const sorted = [...values].sort((left, right) =>
    descending ? compareValues(right, left) : compareValues(left, right),
  );
  if (name === "MODE") {
    let best = sorted[0];
    let bestCount = 0;
    let run = 0;
    for (let index = 0; index < sorted.length; index += 1) {
      run = index > 0 && compareValues(sorted[index], sorted[index - 1]) === 0 ? run + 1 : 1;
      if (run > bestCount) {
        bestCount = run;
        best = sorted[index];
      }
    }
    return best;
  }
  if (name === "PERCENTILE_DISC") {
    const position = Math.max(Math.ceil(percentile * sorted.length), 1);
    return sorted[position - 1];
  }
  const number = (value: unknown): number => {
    const read = isExactNumeric(value) ? Number(externalSqlDomainValue(value)) : value;
    if (typeof read !== "number") throw new TypeError("PERCENTILE_CONT requires numeric input");
    return read;
  };
  const position = percentile * (sorted.length - 1);
  const lower = Math.floor(position);
  const upper = Math.ceil(position);
  const low = number(sorted[lower]);
  if (lower === upper) return low;
  const high = number(sorted[upper]);
  return low + (high - low) * (position - lower);
}

let lastQuantifiedArray: { text: string; members: unknown[] } | undefined;

/**
 * The values a quantified comparison ranges over: a resolved subquery or ARRAY constructor's
 * list, or the members of an array value — NULL when the array itself is NULL, which makes
 * the comparison unknown, as in PostgreSQL. Consecutive rows usually read the same array (a
 * CTE constant, a repeated column value), so the last decoded one is kept.
 */
export function quantifiedMembers<E extends { readonly kind: string }>(
  right: E,
  evaluateValue: (expression: E) => unknown,
): unknown[] | null {
  if (right.kind === "list") {
    return (right as unknown as { items: E[] }).items.map((item) => evaluateValue(item));
  }
  if (right.kind === "subquery") {
    throw new TypeError("ANY/ALL subqueries must be resolved before evaluation");
  }
  const value = evaluateValue(right);
  if (value === null || value === undefined) return null;
  const text = arrayDomainText(value);
  if (text === undefined) throw new TypeError("ANY/ALL take a subquery or an array");
  if (lastQuantifiedArray?.text === text) return lastQuantifiedArray.members;
  const members = (parseJson(text) as unknown[]).map((member) => {
    if (typeof member === "string") return protectedSqlTextValue(member);
    if (typeof member === "object" && member !== null) {
      throw new TypeError("ANY/ALL take a one-dimensional array of scalar values");
    }
    return member;
  });
  lastQuantifiedArray = { text, members };
  return members;
}

/** Splits a quantified operator like "> ANY" into its comparison and quantifier. */
export function parseQuantified(
  operator: PredicateOperator,
): { comparison: ComparisonOperator; quantifier: "any" | "all" } | undefined {
  if (operator.endsWith(" ANY")) {
    return { comparison: operator.slice(0, -4) as ComparisonOperator, quantifier: "any" };
  }
  if (operator.endsWith(" ALL")) {
    return { comparison: operator.slice(0, -4) as ComparisonOperator, quantifier: "all" };
  }
  return undefined;
}

/**
 * SQL quantified comparison over a resolved value list, with three-valued logic: an empty list
 * is false for ANY and true for ALL before any comparison happens; otherwise NULL operands make
 * the result unknown unless a definite answer exists.
 */
export function quantifiedComparison(
  comparison: ComparisonOperator,
  quantifier: "any" | "all",
  left: unknown,
  values: readonly unknown[],
): boolean | null {
  if (values.length === 0) return quantifier === "all";
  if (left === null || left === undefined) return null;
  let sawNull = false;
  for (const value of values) {
    if (value === null || value === undefined) {
      sawNull = true;
      continue;
    }
    const holds = comparisonHolds(comparison, left, value);
    if (quantifier === "any" && holds) return true;
    if (quantifier === "all" && !holds) return false;
  }
  if (sawNull) return null;
  return quantifier === "all";
}

/** Null-safe distinctness: NULL is not distinct from NULL, and distinct from every value. */
export function distinctFromComparison(left: unknown, right: unknown): boolean {
  const leftNull = left === null || left === undefined;
  const rightNull = right === null || right === undefined;
  if (leftNull || rightNull) return leftNull !== rightNull;
  return compareValues(comparable(left), comparable(right)) !== 0;
}

/**
 * Evaluates a boolean expression tree with SQL three-valued logic: comparisons over NULL are
 * unknown (null), AND/OR/NOT propagate unknown, and only the caller collapses unknown to false.
 * Leaf values come from the executor-specific callback so both executors share these semantics.
 */
export function evaluateBooleanExpression(
  expression: Expression,
  evaluateValue: (expression: Expression) => unknown,
): boolean | null {
  if (expression.kind === "logical") {
    const left = evaluateBooleanExpression(expression.left, evaluateValue);
    if (expression.operator === "and") {
      if (left === false) return false;
      const right = evaluateBooleanExpression(expression.right, evaluateValue);
      if (right === false) return false;
      return left === null || right === null ? null : true;
    }
    if (left === true) return true;
    const right = evaluateBooleanExpression(expression.right, evaluateValue);
    if (right === true) return true;
    return left === null || right === null ? null : false;
  }
  if (expression.kind === "not") {
    const value = evaluateBooleanExpression(expression.operand, evaluateValue);
    return value === null ? null : !value;
  }
  if (expression.kind === "exists") {
    throw new TypeError("EXISTS subqueries must be resolved before evaluation");
  }
  if (expression.kind === "condition") {
    const operator = expression.operator;
    if (operator === "IS TRUE") return evaluateBooleanExpression(expression.left, evaluateValue);
    if (operator === "IS NULL" || operator === "IS NOT NULL") {
      const value = evaluateValue(expression.left);
      const isNull = value === null || value === undefined;
      return operator === "IS NULL" ? isNull : !isNull;
    }
    if (operator === "IN" || operator === "NOT IN") {
      if (expression.right.kind !== "list") throw new TypeError("IN requires a value list");
      if (expression.right.items.length === 0) return operator === "NOT IN";
      const probe = evaluateValue(expression.left);
      if (probe === null || probe === undefined) return null;
      let sawNull = false;
      for (const item of expression.right.items) {
        const value = evaluateValue(item);
        if (value === null || value === undefined) {
          sawNull = true;
          continue;
        }
        if (comparable(value) === comparable(probe)) return operator === "IN";
      }
      if (sawNull) return null;
      return operator === "NOT IN";
    }
    {
      const quantified = parseQuantified(operator);
      if (quantified !== undefined) {
        const left = evaluateValue(expression.left);
        const members = quantifiedMembers(expression.right, evaluateValue);
        return members === null
          ? null
          : quantifiedComparison(quantified.comparison, quantified.quantifier, left, members);
      }
    }
    if (
      operator === "LIKE" ||
      operator === "NOT LIKE" ||
      operator === "ILIKE" ||
      operator === "NOT ILIKE" ||
      operator === "SIMILAR TO" ||
      operator === "NOT SIMILAR TO"
    ) {
      const value = externalSqlDomainValue(evaluateValue(expression.left));
      const pattern = externalSqlDomainValue(evaluateValue(expression.right));
      if (value === null || value === undefined || pattern === null || pattern === undefined) {
        return null;
      }
      if (typeof value !== "string" || typeof pattern !== "string") {
        throw new TypeError("LIKE requires string operands");
      }
      const similar = operator === "SIMILAR TO" || operator === "NOT SIMILAR TO";
      const matched = similar
        ? compileSimilarPattern(pattern, expression.escape ?? "\\").test(value)
        : likeMatches(
            pattern,
            value,
            operator === "ILIKE" || operator === "NOT ILIKE",
            expression.escape,
          );
      return operator === "LIKE" || operator === "ILIKE" || operator === "SIMILAR TO"
        ? matched
        : !matched;
    }
    if (operator === "IS DISTINCT FROM" || operator === "IS NOT DISTINCT FROM") {
      const distinct = distinctFromComparison(
        evaluateValue(expression.left),
        evaluateValue(expression.right),
      );
      return operator === "IS DISTINCT FROM" ? distinct : !distinct;
    }
    const evaluatedLeft = evaluateValue(expression.left);
    const evaluatedRight = evaluateValue(expression.right);
    if (
      evaluatedLeft === null ||
      evaluatedLeft === undefined ||
      evaluatedRight === null ||
      evaluatedRight === undefined
    ) {
      return null;
    }
    // Read an untyped string constant in the other side's type before `comparable` turns a
    // datetime into milliseconds, the same decision the vectorized executor makes.
    const [left, right] = coerceComparisonOperands(evaluatedLeft, evaluatedRight);
    const a = comparable(left);
    const b = comparable(right);
    if (operator === "=") return compareValues(a, b) === 0;
    if (operator === "!=" || operator === "<>") return compareValues(a, b) !== 0;
    const comparison = compareValues(a, b);
    if (operator === ">") return comparison > 0;
    if (operator === ">=") return comparison >= 0;
    if (operator === "<") return comparison < 0;
    return comparison <= 0;
  }
  const value = evaluateValue(expression);
  if (value === null || value === undefined) return null;
  if (typeof value === "boolean") return value;
  throw new TypeError("Boolean conditions require boolean operands");
}

export function comparisonHolds(
  operator: PredicateOperator,
  leftValue: unknown,
  rightValue: unknown,
): boolean {
  if (operator === "IS NULL") return leftValue === null || leftValue === undefined;
  if (operator === "IS NOT NULL") return leftValue !== null && leftValue !== undefined;
  if (operator === "IN" || operator === "NOT IN") {
    throw new TypeError("IN is only supported in WHERE predicates");
  }
  if (operator === "IS DISTINCT FROM") return distinctFromComparison(leftValue, rightValue);
  if (operator === "IS NOT DISTINCT FROM") return !distinctFromComparison(leftValue, rightValue);
  if (
    operator === "LIKE" ||
    operator === "NOT LIKE" ||
    operator === "ILIKE" ||
    operator === "NOT ILIKE" ||
    operator === "SIMILAR TO" ||
    operator === "NOT SIMILAR TO"
  ) {
    leftValue = externalSqlDomainValue(leftValue);
    rightValue = externalSqlDomainValue(rightValue);
    if (
      leftValue === null ||
      leftValue === undefined ||
      rightValue === null ||
      rightValue === undefined
    ) {
      return false;
    }
    if (typeof leftValue !== "string" || typeof rightValue !== "string") {
      throw new TypeError("LIKE requires string operands");
    }
    const similar = operator === "SIMILAR TO" || operator === "NOT SIMILAR TO";
    const matched = similar
      ? compileSimilarPattern(rightValue).test(leftValue)
      : likeMatches(rightValue, leftValue, operator === "ILIKE" || operator === "NOT ILIKE");
    return operator === "LIKE" || operator === "ILIKE" || operator === "SIMILAR TO"
      ? matched
      : !matched;
  }
  if (
    leftValue === null ||
    leftValue === undefined ||
    rightValue === null ||
    rightValue === undefined
  )
    return false;
  // NaN keeps the general path: SQL treats it as one value equal to itself.
  if (
    typeof leftValue === "number" &&
    typeof rightValue === "number" &&
    leftValue === leftValue &&
    rightValue === rightValue
  ) {
    if (operator === "=") return leftValue === rightValue;
    if (operator === "!=" || operator === "<>") return leftValue !== rightValue;
    if (operator === ">") return leftValue > rightValue;
    if (operator === ">=") return leftValue >= rightValue;
    if (operator === "<") return leftValue < rightValue;
    return leftValue <= rightValue;
  }
  // An untyped string beside a datetime, number, or boolean reads in that value's type, as
  // PostgreSQL types an unknown-typed literal by its context (`joined >= '2026-01-01'`). Both
  // executors compare through this one function.
  [leftValue, rightValue] = coerceComparisonOperands(leftValue, rightValue);
  const left = comparable(leftValue);
  const right = comparable(rightValue);
  if (operator === "=") return compareValues(left, right) === 0;
  if (operator === "!=" || operator === "<>") return compareValues(left, right) !== 0;
  const comparison = compareValues(left, right);
  if (operator === ">") return comparison > 0;
  if (operator === ">=") return comparison >= 0;
  if (operator === "<") return comparison < 0;
  return comparison <= 0;
}

/**
 * Computes BM25 corpus statistics for every scoring node in the (already cloned) plan by one
 * pass over the base table's rows, and annotates them onto the nodes before evaluation.
 */
function annotateRowFtsStats(
  plan: CompiledQuery,
  tables: ReadonlyMap<string, DatabaseRow[]>,
): void {
  const annotate = (expression: Expression): void => {
    if (expression.kind !== "fts") {
      childExpressions(expression).forEach(annotate);
      return;
    }
    if (expression.op !== "bm25" || expression.stats !== undefined) return;
    if (plan.joins.length > 0) {
      throw new TypeError("BM25 requires a single-table query");
    }
    if (expression.columns === "*") {
      throw new TypeError("Full-text search columns must be expanded before evaluation");
    }
    const terms = cachedQueryTerms(expression.query);
    const accumulator = new FtsStatsAccumulator(terms);
    const columnNames = expression.columns.map((column) => {
      if (column.kind !== "column") {
        throw new TypeError("Full-text search takes column references");
      }
      return column.reference.split(".").at(-1) ?? column.reference;
    });
    for (const row of tables.get(plan.base.table) ?? []) {
      const values = columnNames.map((name) => row[name]);
      const tokens: string[] = [];
      for (const value of values) {
        const rendered = renderDocumentValue(value);
        if (rendered === undefined) continue;
        tokens.push(...ftsTokenize(rendered));
      }
      accumulator.addDocument(tokens);
    }
    expression.stats = accumulator.stats;
  };
  forEachBlockExpression(plan, annotate);
}

function resolveColumn(context: RowContext, reference: string): unknown {
  const parts = reference.split(".");
  if (parts.length === 2) {
    const alias = parts[0] ?? "";
    if (!(alias in context)) throw new TypeError(`Unknown table alias: ${alias}`);
    return context[alias]?.[parts[1] ?? ""];
  }
  const name = parts[0] ?? "";
  const rows = Object.values(context);
  const matches = rows.filter((row) => row !== undefined && name in row);
  // An outer join's missing side has no row to name its columns; a bare name no present row
  // has is that side's NULL, as the vectorized executor resolves it from the schema.
  if (matches.length === 0 && rows.includes(undefined)) return null;
  if (matches.length !== 1) throw new TypeError(`Ambiguous or missing column: ${reference}`);
  return matches[0]?.[name];
}

export function hasAggregate(expression: Expression): boolean {
  if (expression.kind === "call" && aggregateNames.has(expression.name as AggregateName)) {
    return true;
  }
  return childExpressions(expression).some(hasAggregate);
}

function hasWindow(expression: Expression): boolean {
  if (expression.kind === "window") return true;
  return childExpressions(expression).some(hasWindow);
}

/**
 * The parser's prefix minus: `-x` is read as `-1 * x` with a bare -1 leaf that no SQL spelling
 * makes (an explicit `-1` has its own prefix node, so its left leaf is never this one).
 */
export function isUnaryMinus(expression: Expression): boolean {
  return (
    expression.kind === "binary" &&
    expression.operator === "*" &&
    expression.left.kind === "literal" &&
    expression.left.value === -1 &&
    expression.left.decimal !== true &&
    expression.left.exactText === undefined &&
    expression.left.internalSqlValue !== true
  );
}

/** ARRAY_AGG as the front end writes it: an adapter around JSON_ARRAYAGG. */
export function isArrayAggregate(expression: Expression): boolean {
  return (
    expression.kind === "call" &&
    expression.name === "MINNOW_ARRAY_FROM_JSON" &&
    expression.arguments[0] !== undefined &&
    isAggregateCall(expression.arguments[0])
  );
}

/** One root aggregate call, using the same canonical set as parsing and execution. */
export function isAggregateCall(
  expression: Expression,
): expression is Extract<Expression, { kind: "call" }> & { name: AggregateName } {
  return expression.kind === "call" && aggregateNames.has(expression.name as AggregateName);
}

/**
 * Whether a non-aggregate select expression is a function of the grouping expressions: it is one
 * of them, or every column it reads sits inside a subexpression that is one of them. PostgreSQL
 * accepts `FLOOR(amount / 25) * 25` grouped by `FLOOR(amount / 25)` on exactly this rule.
 */
function normalizeGroupingExpr(
  expression: Expression,
  singleAlias: string | undefined,
): Expression {
  if (singleAlias === undefined) return expression;
  if (expression.kind === "column") {
    const idSrc = identifierSource(expression);
    let colName: string | undefined;
    if (idSrc !== undefined) {
      if (idSrc.parts.length === 1) colName = idSrc.parts[0];
      else if (idSrc.parts.length === 2 && idSrc.parts[0] === singleAlias) colName = idSrc.parts[1];
    } else if (rowFieldSource(expression) === undefined) {
      const dot = expression.reference.indexOf(".");
      if (dot === -1) colName = expression.reference;
      else if (expression.reference.slice(0, dot) === singleAlias) {
        colName = expression.reference.slice(dot + 1);
      }
    }
    if (colName !== undefined) {
      const normalized: Expression = { kind: "column", reference: colName };
      if (colName.includes(".")) rememberIdentifierSource(normalized, [colName], [true]);
      return normalized;
    }
    return expression;
  }
  return mapChildExpressions(expression, (child) => normalizeGroupingExpr(child, singleAlias));
}

function groupedExpression(
  expression: Expression,
  grouped: ReadonlySet<string>,
  singleAlias: string | undefined,
): boolean {
  if (
    grouped.has(encodeQueryIdentity(expression)) ||
    (singleAlias !== undefined &&
      grouped.has(encodeQueryIdentity(normalizeGroupingExpr(expression, singleAlias))))
  ) {
    return true;
  }
  // A full-text node reads its row's searchable columns even when MATCH(*) lists none, so it
  // is only grouped when the GROUP BY names it outright.
  if (expression.kind === "column" || containsFtsExpression(expression)) return false;
  const children = childExpressions(expression);
  if (children.length === 0) return expressionColumns(expression).length === 0;
  return children.every(
    (child) =>
      expressionColumns(child).length === 0 || groupedExpression(child, grouped, singleAlias),
  );
}

function sourceEffectiveColumns(
  source: TableSource,
  lookupCols: (tableName: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  const baseCols = sourceWildcardColumns(source, lookupCols);
  if (source.columnAliases === undefined) return baseCols;
  if (baseCols === undefined) return undefined;
  return baseCols.map((col, index) => source.columnAliases?.[index] ?? col);
}

export type MergedJoinTypeTag =
  | "int2"
  | "int4"
  | "int8"
  | "numeric"
  | "float4"
  | "float8"
  | "date"
  | "timestamp"
  | "timestamptz"
  | "text";

export interface MergedJoinType {
  readonly tag: MergedJoinTypeTag;
  /** Explicit numeric(p,s) typmod (`"p:s"`); absent means unconstrained (`atttypmod = -1`). */
  readonly typmod?: string;
}

export type MergedJoinColumnTypeLookup = (
  tableName: string,
  columnName: string,
) => MergedJoinType | undefined;

const MERGED_NUMERIC_RANK: Readonly<Record<string, number>> = {
  int2: 1,
  int4: 2,
  int8: 3,
  numeric: 4,
  float4: 5,
  float8: 6,
};

const MERGED_TEMPORAL_RANK: Readonly<Record<string, number>> = {
  date: 1,
  timestamp: 2,
  timestamptz: 3,
};

function qualifiedColumnExpr(alias: string, col: string): Extract<Expression, { kind: "column" }> {
  const expr: Extract<Expression, { kind: "column" }> = {
    kind: "column",
    reference: `${alias}.${col}`,
  };
  if (alias.includes(".") || col.includes(".")) {
    rememberIdentifierSource(expr, [alias, col], [alias.includes("."), col.includes(".")]);
  }
  return expr;
}

function mergedTypesEqual(
  leftType: MergedJoinType | undefined,
  rightType: MergedJoinType | undefined,
): boolean {
  if (leftType === undefined || rightType === undefined) return false;
  return leftType.tag === rightType.tag && leftType.typmod === rightType.typmod;
}

/**
 * PostgreSQL `select_common_type` + `select_common_typmod` over the implicit widening chains
 * (`int2 < int4 < int8 < numeric < float4 < float8` and `date < timestamp < timestamptz`).
 * Differing numeric typmods or mixed numeric+integer widen to unconstrained `numeric` (`typmod: undefined`).
 */
function commonMergedJoinType(
  leftType: MergedJoinType | undefined,
  rightType: MergedJoinType | undefined,
): MergedJoinType | undefined {
  if (leftType === undefined || rightType === undefined) return undefined;
  if (leftType.tag === "text" || rightType.tag === "text") return undefined;
  if (leftType.tag === rightType.tag) {
    return leftType.typmod === rightType.typmod ? leftType : { tag: leftType.tag };
  }
  const ln = MERGED_NUMERIC_RANK[leftType.tag];
  const rn = MERGED_NUMERIC_RANK[rightType.tag];
  if (ln !== undefined && rn !== undefined) {
    return { tag: rn > ln ? rightType.tag : leftType.tag };
  }
  const lt = MERGED_TEMPORAL_RANK[leftType.tag];
  const rt = MERGED_TEMPORAL_RANK[rightType.tag];
  if (lt !== undefined && rt !== undefined) {
    return { tag: rt > lt ? rightType.tag : leftType.tag };
  }
  return undefined;
}

function widenMergedJoinType(
  leftType: MergedJoinType | undefined,
  rightType: MergedJoinType | undefined,
): MergedJoinType | undefined {
  if (leftType === undefined) return rightType;
  if (rightType === undefined) return leftType;
  if (leftType.tag === "text" && rightType.tag === "text") return { tag: "text" };
  return commonMergedJoinType(leftType, rightType);
}

export function isSyntheticDistinctSource(source: TableSource): boolean {
  return (
    source.derived !== undefined &&
    isMinted(source.alias) &&
    (source.alias === `${NUL}distinct${NUL}` || source.alias === `${NUL}distinct on${NUL}`)
  );
}

function castExprForMergedType(expr: Expression, target: MergedJoinType): Expression {
  let targetLiteral: Extract<Expression, { kind: "literal" }>;
  switch (target.tag) {
    case "int2":
      targetLiteral = { kind: "literal", value: "number-integer", declaredTypeName: "smallint" };
      break;
    case "int4":
      targetLiteral = { kind: "literal", value: "number-integer", declaredTypeName: "integer" };
      break;
    case "int8":
      targetLiteral = { kind: "literal", value: "number-integer", declaredTypeName: "bigint" };
      break;
    case "numeric":
      targetLiteral = { kind: "literal", value: `numeric:${target.typmod ?? ":"}` };
      break;
    case "float4":
      targetLiteral = { kind: "literal", value: "number", declaredTypeName: "real" };
      break;
    case "float8":
      targetLiteral = { kind: "literal", value: "number", declaredTypeName: "double precision" };
      break;
    case "date":
      targetLiteral = { kind: "literal", value: "date" };
      break;
    case "timestamp":
      targetLiteral = { kind: "literal", value: "datetime", timestamp: true };
      break;
    case "timestamptz":
      targetLiteral = { kind: "literal", value: "datetime" };
      break;
    case "text":
      targetLiteral = { kind: "literal", value: "string" };
      break;
  }
  return {
    kind: "call",
    name: "CAST",
    arguments: [copyLowered(expr), targetLiteral],
  };
}

function inferAggregateMergedType(
  name: string,
  argType: MergedJoinType | undefined,
): MergedJoinType | undefined {
  if (name === "COUNT") return { tag: "int8" };
  if (name === "SUM") {
    if (argType === undefined) return undefined;
    if (argType.tag === "int2" || argType.tag === "int4") return { tag: "int8" };
    if (argType.tag === "int8" || argType.tag === "numeric") {
      return { tag: "numeric" };
    }
    if (argType.tag === "float4" || argType.tag === "float8") return { tag: argType.tag };
    return undefined;
  }
  if (name === "AVG") {
    if (argType === undefined) return undefined;
    if (argType.tag === "int2" || argType.tag === "int4" || argType.tag === "int8") {
      return { tag: "numeric" };
    }
    if (argType.tag === "numeric") return { tag: "numeric" };
    if (argType.tag === "float4" || argType.tag === "float8") return { tag: "float8" };
    return undefined;
  }
  if (name === "MIN" || name === "MAX") {
    return argType === undefined ? undefined : { tag: argType.tag };
  }
  return undefined;
}

function isUntypedNullLiteral(expression: Expression): boolean {
  if (expression.kind !== "literal") return false;
  if (expression.value === null) return true;
  // In PostgreSQL, bare string literals have type `unknown` (typmod -1), just like untyped NULL.
  return (
    typeof expression.value === "string" &&
    expression.internalSqlValue !== true &&
    expression.sqlDomain === undefined &&
    expression.timestamp !== true
  );
}

function isIntervalExpression(expression: Expression): boolean {
  if (expression.kind === "literal") return expression.sqlDomain?.kind === "interval";
  if (expression.kind === "binary" && isUnaryMinus(expression)) {
    return isIntervalExpression(expression.right);
  }
  if (expression.kind === "call") {
    const name: string = expression.name;
    if (name === "CAST" && expression.arguments[1]?.kind === "literal") {
      return expression.arguments[1].value === "interval";
    }
    return (
      name === "MAKE_INTERVAL" ||
      name === "AGE" ||
      name === "JUSTIFY_DAYS" ||
      name === "JUSTIFY_HOURS" ||
      name === "JUSTIFY_INTERVAL"
    );
  }
  return false;
}

function isTimeExpression(expression: Expression): boolean {
  if (expression.kind === "literal") return expression.sqlDomain?.kind === "time";
  if (expression.kind === "call") {
    const name: string = expression.name;
    if (name === "CAST" && expression.arguments[1]?.kind === "literal") {
      return expression.arguments[1].value === "time";
    }
    return name === "CURRENT_TIME" || name === "LOCALTIME" || name === "MAKE_TIME";
  }
  return false;
}

const MERGED_TEXT_FNS = new Set(
  "UPPER LOWER INITCAP TRIM LTRIM RTRIM BTRIM SUBSTRING SUBSTR LEFT RIGHT LPAD RPAD REPEAT REPLACE REVERSE TRANSLATE CHR CONCAT CONCAT_WS SPLIT_PART REGEXP_REPLACE REGEXP_SUBSTR MD5 ENCODE FORMAT TO_CHAR QUOTE_IDENT QUOTE_LITERAL QUOTE_NULLABLE STRING_AGG MINNOW_JSON_GET_TEXT".split(
    " ",
  ),
);
const MERGED_ROUND_FNS = new Set(["SIGN", "CEIL", "CEILING", "FLOOR", "TRUNC", "ROUND"]);
const MERGED_SQRT_FNS = new Set(["SQRT", "LN", "LOG", "LOG10", "EXP"]);
const MERGED_FLOAT8_1ARG_FNS = new Set([
  "SIN",
  "COS",
  "TAN",
  "ASIN",
  "ACOS",
  "ATAN",
  "CBRT",
  "DEGREES",
  "RADIANS",
]);
const MERGED_INT4_TEXT_1ARG_FNS = new Set([
  "LENGTH",
  "CHAR_LENGTH",
  "CHARACTER_LENGTH",
  "OCTET_LENGTH",
  "BIT_LENGTH",
  "ASCII",
]);
const MERGED_ARRAY_INT4_FNS = new Set([
  "CARDINALITY",
  "ARRAY_LENGTH",
  "ARRAY_UPPER",
  "ARRAY_LOWER",
  "ARRAY_NDIMS",
]);
const MERGED_DECLARED_TAGS: Readonly<Record<string, MergedJoinType["tag"]>> = {
  smallint: "int2",
  integer: "int4",
  bigint: "int8",
  real: "float4",
  "double precision": "float8",
};

function inferCommonMergedTypes(
  items: ReadonlyArray<readonly [Expression, CompiledQuery | undefined]>,
  initialUntypedNull: boolean,
  lookupCols: (tableName: string) => readonly string[] | undefined,
  columnTypeOf: MergedJoinColumnTypeLookup | undefined,
  depth: number,
): MergedJoinType | undefined {
  let common: MergedJoinType | undefined;
  let hasUntypedNull = initialUntypedNull;
  for (const [expr, ctx] of items) {
    if (isUntypedNullLiteral(expr)) {
      hasUntypedNull = true;
      continue;
    }
    const inferred = inferMergedExpressionType(expr, ctx, lookupCols, columnTypeOf, depth + 1);
    if (inferred === undefined) return undefined;
    common = widenMergedJoinType(common, inferred);
    if (common === undefined) return undefined;
  }
  return common !== undefined && hasUntypedNull ? { tag: common.tag } : common;
}

export function inferMergedExpressionType(
  expression: Expression,
  block: CompiledQuery | undefined,
  lookupCols: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
  depth = 0,
): MergedJoinType | undefined {
  if (depth > 16) return undefined;
  const inferSub = (e: Expression, b = block) =>
    inferMergedExpressionType(e, b, lookupCols, columnTypeOf, depth + 1);
  if (expression.kind === "literal") {
    if (expression.sqlDomain?.kind === "date") return { tag: "date" };
    if (expression.timestamp === true) return { tag: "timestamp" };
    if (expression.value instanceof Date) return { tag: "timestamptz" };
    if (typeof expression.value === "bigint") return { tag: "int8" };
    if (typeof expression.value === "number") {
      if (expression.decimal === true || !Number.isInteger(expression.value))
        return { tag: "numeric" };
      return {
        tag: expression.value >= -2147483648 && expression.value <= 2147483647 ? "int4" : "int8",
      };
    }
    return undefined;
  }
  if (expression.kind === "binary" && isUnaryMinus(expression)) {
    const inner = inferSub(expression.right);
    return inner === undefined || MERGED_NUMERIC_RANK[inner.tag] === undefined
      ? undefined
      : { tag: inner.tag };
  }
  if (expression.kind === "case") {
    const entries: Array<readonly [Expression, CompiledQuery | undefined]> =
      expression.branches.map((b) => [b.then, block]);
    if (expression.otherwise !== undefined) entries.push([expression.otherwise, block]);
    return inferCommonMergedTypes(
      entries,
      expression.otherwise === undefined,
      lookupCols,
      columnTypeOf,
      depth,
    );
  }
  if (expression.kind === "window") {
    if (
      expression.name === "ROW_NUMBER" ||
      expression.name === "RANK" ||
      expression.name === "DENSE_RANK" ||
      expression.name === "COUNT"
    )
      return { tag: "int8" };
    if (expression.name === "NTILE") return { tag: "int4" };
    if (expression.name === "PERCENT_RANK" || expression.name === "CUME_DIST")
      return { tag: "float8" };
    const argType = expression.argument === undefined ? undefined : inferSub(expression.argument);
    if (expression.name === "SUM" || expression.name === "AVG")
      return inferAggregateMergedType(expression.name, argType);
    return argType === undefined ? undefined : { tag: argType.tag };
  }
  if (expression.kind === "subquery") {
    const firstItem = expression.block.select[0];
    return firstItem === undefined ? undefined : inferSub(firstItem.expression, expression.block);
  }
  if (expression.kind === "call") {
    const callName: string = expression.name;
    const args = expression.arguments;
    if (callName === "CAST" && args[1]?.kind === "literal") {
      const target = args[1];
      const declaredTag =
        target.declaredTypeName === undefined
          ? undefined
          : MERGED_DECLARED_TAGS[target.declaredTypeName];
      if (declaredTag !== undefined) return { tag: declaredTag };
      if (typeof target.value === "string") {
        if (target.value.startsWith("numeric:")) {
          const rest = target.value.slice(8);
          return rest !== ":" && rest !== "" && !rest.startsWith("!")
            ? { tag: "numeric", typmod: rest }
            : { tag: "numeric" };
        }
        if (target.value === "date") return { tag: "date" };
        if (target.value === "datetime")
          return { tag: target.timestamp === true ? "timestamp" : "timestamptz" };
        if (target.value === "string") return { tag: "text" };
      }
      return undefined;
    }
    if (
      callName === "COUNT" ||
      callName === "SUM" ||
      callName === "AVG" ||
      callName === "MIN" ||
      callName === "MAX"
    ) {
      return inferAggregateMergedType(
        callName,
        args[0] === undefined ? undefined : inferSub(args[0]),
      );
    }
    const inferArg = (index: number): MergedJoinType | undefined => {
      const arg = args[index];
      return arg === undefined ? undefined : inferSub(arg);
    };
    const isNumericType = (t: MergedJoinType | undefined): t is MergedJoinType =>
      t !== undefined && MERGED_NUMERIC_RANK[t.tag] !== undefined;
    const isExactNumericType = (t: MergedJoinType | undefined): t is MergedJoinType =>
      t !== undefined &&
      (t.tag === "int2" || t.tag === "int4" || t.tag === "int8" || t.tag === "numeric");
    const isInt2OrInt4Type = (t: MergedJoinType | undefined): t is MergedJoinType =>
      t !== undefined && (t.tag === "int2" || t.tag === "int4");
    const isTextOrUnknownExpr = (
      expr: Expression | undefined,
      subDepth = 0,
      ctxBlock: CompiledQuery | undefined = block,
    ): boolean => {
      if (expr === undefined || subDepth > 8) return false;
      if (isUntypedNullLiteral(expr)) return true;
      const inferred = inferSub(expr, ctxBlock);
      if (inferred !== undefined) return inferred.tag === "text";
      if (expr.kind === "case") {
        return (
          expr.branches.every((b) => isTextOrUnknownExpr(b.then, subDepth + 1, ctxBlock)) &&
          (expr.otherwise === undefined ||
            isTextOrUnknownExpr(expr.otherwise, subDepth + 1, ctxBlock))
        );
      }
      if (expr.kind === "binary" && expr.operator === "||") {
        return (
          isTextOrUnknownExpr(expr.left, subDepth + 1, ctxBlock) ||
          isTextOrUnknownExpr(expr.right, subDepth + 1, ctxBlock)
        );
      }
      if (expr.kind === "subquery") {
        const first = expr.block.select.length === 1 ? expr.block.select[0] : undefined;
        return (
          first !== undefined && isTextOrUnknownExpr(first.expression, subDepth + 1, expr.block)
        );
      }
      if (expr.kind === "call") {
        const fn: string = expr.name;
        if (
          fn === "COALESCE" ||
          fn === "NULLIF" ||
          fn === "GREATEST" ||
          fn === "LEAST" ||
          fn === "MIN" ||
          fn === "MAX"
        ) {
          return (
            expr.arguments.length > 0 &&
            expr.arguments.every((a) => isTextOrUnknownExpr(a, subDepth + 1, ctxBlock))
          );
        }
      }
      return false;
    };
    const isTextOrUnknownArg = (index: number): boolean => isTextOrUnknownExpr(args[index]);
    const isArrayArg = (index: number): boolean => {
      const arg = args[index];
      if (arg?.kind !== "call") return false;
      const argName: string = arg.name;
      return (
        argName === "ARRAY" ||
        argName === "ARRAY_AGG" ||
        (arg.name === "CAST" &&
          arg.arguments[1]?.kind === "literal" &&
          typeof arg.arguments[1].value === "string" &&
          arg.arguments[1].value.startsWith("array:"))
      );
    };
    if (MERGED_TEXT_FNS.has(callName)) return { tag: "text" };
    if (callName === "ABS") {
      if (args.length !== 1) return undefined;
      const argType = inferArg(0);
      return isNumericType(argType) ? { tag: argType.tag } : undefined;
    }
    if (MERGED_ROUND_FNS.has(callName)) {
      if ((callName === "ROUND" || callName === "TRUNC") && args.length === 2) {
        const l = inferArg(0);
        return isExactNumericType(l) && isInt2OrInt4Type(inferArg(1))
          ? { tag: "numeric" }
          : undefined;
      }
      if (args.length !== 1) return undefined;
      const argType = inferArg(0);
      if (!isNumericType(argType)) return undefined;
      return argType.tag === "numeric" ? { tag: "numeric" } : { tag: "float8" };
    }
    if (callName === "MOD" || callName === "GCD" || callName === "LCM") {
      if (args.length !== 2) return undefined;
      const l = inferArg(0);
      const r = inferArg(1);
      if (!isExactNumericType(l) || !isExactNumericType(r)) return undefined;
      if ((callName === "GCD" || callName === "LCM") && l.tag === "int2" && r.tag === "int2")
        return undefined;
      const common = commonMergedJoinType(l, r);
      return common === undefined ? undefined : { tag: common.tag };
    }
    if (callName === "DIV") {
      if (args.length !== 2) return undefined;
      const l = inferArg(0);
      const r = inferArg(1);
      return isExactNumericType(l) && isExactNumericType(r) ? { tag: "numeric" } : undefined;
    }
    if (callName === "POWER") {
      if (args.length !== 2) return undefined;
      const l = inferArg(0);
      const r = inferArg(1);
      if (!isNumericType(l) || !isNumericType(r)) return undefined;
      if (l.tag === "float4" || l.tag === "float8" || r.tag === "float4" || r.tag === "float8")
        return { tag: "float8" };
      return l.tag === "numeric" || r.tag === "numeric" ? { tag: "numeric" } : { tag: "float8" };
    }
    if (MERGED_SQRT_FNS.has(callName)) {
      if (callName === "LOG" && args.length === 2) {
        const l = inferArg(0);
        const r = inferArg(1);
        return isExactNumericType(l) && isExactNumericType(r) ? { tag: "numeric" } : undefined;
      }
      if (args.length !== 1) return undefined;
      const argType = inferArg(0);
      if (!isNumericType(argType)) return undefined;
      return argType.tag === "numeric" ? { tag: "numeric" } : { tag: "float8" };
    }
    if (MERGED_FLOAT8_1ARG_FNS.has(callName))
      return args.length === 1 && isNumericType(inferArg(0)) ? { tag: "float8" } : undefined;
    if (callName === "ATAN2")
      return args.length === 2 && isNumericType(inferArg(0)) && isNumericType(inferArg(1))
        ? { tag: "float8" }
        : undefined;
    if (callName === "PI" || callName === "RANDOM")
      return args.length === 0 ? { tag: "float8" } : undefined;
    if (callName === "DATE_PART" || callName === "EXTRACT") {
      if (args.length !== 2 || !isTextOrUnknownArg(0) || args[1] === undefined) return undefined;
      const targetType = inferArg(1);
      if (
        (targetType === undefined || MERGED_TEMPORAL_RANK[targetType.tag] === undefined) &&
        !isIntervalExpression(args[1]) &&
        !isTimeExpression(args[1])
      )
        return undefined;
      return callName === "EXTRACT" ? { tag: "numeric" } : { tag: "float8" };
    }
    if (callName === "WIDTH_BUCKET") {
      return args.length === 4 &&
        isNumericType(inferArg(0)) &&
        isNumericType(inferArg(1)) &&
        isNumericType(inferArg(2)) &&
        isInt2OrInt4Type(inferArg(3))
        ? { tag: "int4" }
        : undefined;
    }
    if (MERGED_INT4_TEXT_1ARG_FNS.has(callName))
      return args.length === 1 && isTextOrUnknownArg(0) ? { tag: "int4" } : undefined;
    if (callName === "STRPOS" || callName === "INSTR" || callName === "POSITION")
      return args.length === 2 && isTextOrUnknownArg(0) && isTextOrUnknownArg(1)
        ? { tag: "int4" }
        : undefined;
    if (callName === "NUM_NULLS" || callName === "NUM_NONNULLS") return { tag: "int4" };
    if (MERGED_ARRAY_INT4_FNS.has(callName)) return isArrayArg(0) ? { tag: "int4" } : undefined;
    if (callName === "NEXTVAL" || callName === "CURRVAL")
      return args.length === 1 && isTextOrUnknownArg(0) ? { tag: "int8" } : undefined;
    if (callName === "SETVAL")
      return (args.length === 2 || args.length === 3) &&
        isTextOrUnknownArg(0) &&
        isExactNumericType(inferArg(1))
        ? { tag: "int8" }
        : undefined;
    if (callName === "CURRENT_DATE") return args.length === 0 ? { tag: "date" } : undefined;
    if (callName === "MAKE_DATE")
      return args.length === 3 &&
        isInt2OrInt4Type(inferArg(0)) &&
        isInt2OrInt4Type(inferArg(1)) &&
        isInt2OrInt4Type(inferArg(2))
        ? { tag: "date" }
        : undefined;
    if (callName === "TO_DATE")
      return args.length === 2 && isTextOrUnknownArg(0) && isTextOrUnknownArg(1)
        ? { tag: "date" }
        : undefined;
    if (callName === "MAKE_TIMESTAMP")
      return args.length === 6 &&
        isInt2OrInt4Type(inferArg(0)) &&
        isInt2OrInt4Type(inferArg(1)) &&
        isInt2OrInt4Type(inferArg(2)) &&
        isInt2OrInt4Type(inferArg(3)) &&
        isInt2OrInt4Type(inferArg(4)) &&
        isNumericType(inferArg(5))
        ? { tag: "timestamp" }
        : undefined;
    if (callName === "CURRENT_TIMESTAMP")
      return args.length <= 1 ? { tag: "timestamptz" } : undefined;
    if (callName === "TO_TIMESTAMP") {
      if (args.length === 1) return isNumericType(inferArg(0)) ? { tag: "timestamptz" } : undefined;
      return args.length === 2 && isTextOrUnknownArg(0) && isTextOrUnknownArg(1)
        ? { tag: "timestamptz" }
        : undefined;
    }
    if (callName === "DATE_ADD") {
      const ok =
        (args[2] !== undefined && intervalArithmeticSource(args[2]) !== undefined) ||
        ((args.length === 2 || args.length === 3) &&
          args[1] !== undefined &&
          isIntervalExpression(args[1]));
      if (!ok) return undefined;
      const target = inferArg(0);
      if (target?.tag === "timestamptz") return { tag: "timestamptz" };
      if (target?.tag === "date" || target?.tag === "timestamp") return { tag: "timestamp" };
      return undefined;
    }
    if (callName === "DATE_TRUNC") {
      if (
        (args.length !== 2 && args.length !== 3) ||
        !isTextOrUnknownArg(0) ||
        (args.length === 3 && !isTextOrUnknownArg(2))
      )
        return undefined;
      const target = inferArg(1);
      if (target?.tag === "timestamptz" || target?.tag === "date") return { tag: "timestamptz" };
      if (target?.tag === "timestamp") return { tag: "timestamp" };
      return undefined;
    }
    if (callName === "NULLIF") {
      const a = inferArg(0);
      const b = inferArg(1);
      if (a === undefined) {
        return args[0] !== undefined && isUntypedNullLiteral(args[0]) && b !== undefined
          ? { tag: b.tag }
          : undefined;
      }
      if (b === undefined)
        return args[1] !== undefined && isUntypedNullLiteral(args[1]) ? a : undefined;
      const compatible =
        (MERGED_NUMERIC_RANK[a.tag] !== undefined && MERGED_NUMERIC_RANK[b.tag] !== undefined) ||
        (MERGED_TEMPORAL_RANK[a.tag] !== undefined && MERGED_TEMPORAL_RANK[b.tag] !== undefined) ||
        (a.tag === "text" && b.tag === "text");
      if (!compatible) return undefined;
      if (a.tag === "int2" || a.tag === "int4" || a.tag === "int8") {
        if (b.tag === "numeric") return { tag: "numeric" };
        if (b.tag === "float4" || b.tag === "float8") return { tag: "float8" };
        return a;
      }
      if (a.tag === "numeric" && (b.tag === "float4" || b.tag === "float8"))
        return { tag: "float8" };
      return a;
    }
    if (callName === "COALESCE" || callName === "GREATEST" || callName === "LEAST") {
      return inferCommonMergedTypes(
        args.map((a) => [a, block] as const),
        false,
        lookupCols,
        columnTypeOf,
        depth,
      );
    }
    return undefined;
  }
  if (expression.kind === "binary") {
    if (
      expression.operator === "+" ||
      expression.operator === "-" ||
      expression.operator === "*" ||
      expression.operator === "/" ||
      expression.operator === "%"
    ) {
      const l = inferMergedExpressionType(
        expression.left,
        block,
        lookupCols,
        columnTypeOf,
        depth + 1,
      );
      const r = inferMergedExpressionType(
        expression.right,
        block,
        lookupCols,
        columnTypeOf,
        depth + 1,
      );
      // Temporal arithmetic (PostgreSQL 18.3):
      // date - date -> int4; date +/- int -> date; date +/- interval|time -> timestamp;
      // timestamp +/- interval -> timestamp; timestamptz +/- interval -> timestamptz;
      // timestamp|timestamptz - timestamp|timestamptz -> interval (undefined).
      if (expression.operator === "+" || expression.operator === "-") {
        if (l?.tag === "date" && r?.tag === "date") {
          return expression.operator === "-" ? { tag: "int4" } : undefined;
        }
        if (
          (l?.tag === "timestamp" || l?.tag === "timestamptz") &&
          (r?.tag === "timestamp" || r?.tag === "timestamptz" || r?.tag === "date")
        ) {
          return undefined;
        }
        if (l?.tag === "date") {
          if (r?.tag === "int2" || r?.tag === "int4") return { tag: "date" };
          if (isIntervalExpression(expression.right) || isTimeExpression(expression.right)) {
            return { tag: "timestamp" };
          }
          return undefined;
        }
        if (r?.tag === "date") {
          if (expression.operator !== "+") return undefined;
          if (l?.tag === "int2" || l?.tag === "int4") return { tag: "date" };
          if (isIntervalExpression(expression.left) || isTimeExpression(expression.left)) {
            return { tag: "timestamp" };
          }
          return undefined;
        }
        if (l?.tag === "timestamp" || l?.tag === "timestamptz") {
          return isIntervalExpression(expression.right) ? { tag: l.tag } : undefined;
        }
        if (r?.tag === "timestamp" || r?.tag === "timestamptz") {
          return expression.operator === "+" && isIntervalExpression(expression.left)
            ? { tag: r.tag }
            : undefined;
        }
      }
      if (l === undefined || r === undefined) return undefined;
      if (MERGED_NUMERIC_RANK[l.tag] === undefined || MERGED_NUMERIC_RANK[r.tag] === undefined) {
        return undefined;
      }
      if (
        expression.operator === "%" &&
        (l.tag === "float4" || l.tag === "float8" || r.tag === "float4" || r.tag === "float8")
      ) {
        return undefined;
      }
      if (
        (l.tag === "float4" && r.tag !== "float4") ||
        (r.tag === "float4" && l.tag !== "float4")
      ) {
        return { tag: "float8" };
      }
      const common = commonMergedJoinType(l, r);
      return common === undefined ? undefined : { tag: common.tag };
    }
    return undefined;
  }
  if (expression.kind === "column" && block !== undefined) {
    const colParts = columnExprParts(expression);
    if (colParts === undefined) return undefined;
    const sources = [block.base, ...block.joins];
    if (colParts.qualifier !== undefined) {
      const source = sources.find((s) => s.alias === colParts.qualifier);
      return source === undefined
        ? undefined
        : sourceMergedColumnType(source, colParts.column, lookupCols, columnTypeOf, depth + 1);
    }
    const ownership = sourceColumnOwnership(block.base, block.joins, lookupCols, columnTypeOf);
    const mergedType = ownership?.typeOf(colParts.column);
    if (mergedType !== undefined) return mergedType;
    const ownerAlias = ownership?.ownerOf(colParts.column);
    const owner =
      ownerAlias === undefined ? undefined : sources.find((s) => s.alias === ownerAlias);
    return owner === undefined
      ? undefined
      : sourceMergedColumnType(owner, colParts.column, lookupCols, columnTypeOf, depth + 1);
  }
  return undefined;
}

function sourceMergedColumnType(
  source: TableSource,
  columnName: string,
  lookupCols: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
  depth = 0,
): MergedJoinType | undefined {
  if (depth > 16) return undefined;
  if (source.cte !== undefined) {
    const body = source.cte.body;
    const direct =
      source.columnAliases === undefined
        ? body.select.find((s) => s.alias === columnName)
        : body.select[source.columnAliases.indexOf(columnName)];
    if (direct !== undefined) {
      return inferMergedExpressionType(
        direct.expression,
        body,
        lookupCols,
        columnTypeOf,
        depth + 1,
      );
    }
  }
  const cols = sourceEffectiveColumns(source, lookupCols);
  const colIndex =
    cols?.findIndex((c) => {
      const sep = c.indexOf(NUL);
      return (sep > 0 ? c.slice(0, sep) : c) === columnName;
    }) ?? -1;
  if (
    source.derived?.base.union !== undefined &&
    source.derived.select[0]?.expression.kind === "wildcard"
  ) {
    if (colIndex === -1) return undefined;
    let common: MergedJoinType | undefined;
    let hasUntypedNull = false;
    for (const member of source.derived.base.union.blocks) {
      const visible = member.select.filter((s) => !isMinted(s.alias));
      const item = visible[colIndex];
      if (item === undefined) continue;
      if (isUntypedNullLiteral(item.expression)) {
        hasUntypedNull = true;
        continue;
      }
      const mt = inferMergedExpressionType(
        item.expression,
        member,
        lookupCols,
        columnTypeOf,
        depth + 1,
      );
      if (mt === undefined) return undefined;
      common = widenMergedJoinType(common, mt);
      if (common === undefined) return undefined;
    }
    return common !== undefined && hasUntypedNull ? { tag: common.tag } : common;
  }
  if (source.derived !== undefined) {
    if (isMinted(columnName)) {
      const direct = source.derived.select.find((s) => s.alias === columnName);
      return direct === undefined
        ? undefined
        : inferMergedExpressionType(
            direct.expression,
            source.derived,
            lookupCols,
            columnTypeOf,
            depth + 1,
          );
    }
    if (colIndex === -1) return undefined;
    if (
      source.derived.select.length === 1 &&
      source.derived.select[0]?.expression.kind === "wildcard" &&
      source.derived.select[0].expression.table === undefined
    ) {
      const innerCols = sourceWildcardColumns(source, lookupCols);
      const rawInnerCol = innerCols?.[colIndex];
      if (rawInnerCol === undefined) return undefined;
      const sep = rawInnerCol.indexOf(NUL);
      const innerCol = sep > 0 ? rawInnerCol.slice(0, sep) : rawInnerCol;
      if (source.derived.joins.length === 0) {
        return sourceMergedColumnType(
          source.derived.base,
          innerCol,
          lookupCols,
          columnTypeOf,
          depth + 1,
        );
      }
      const ownership = sourceColumnOwnership(
        source.derived.base,
        source.derived.joins,
        lookupCols,
        columnTypeOf,
      );
      const mergedType = ownership?.typeOf(innerCol);
      if (mergedType !== undefined) return mergedType;
      const ownerAlias = ownership?.ownerOf(innerCol);
      const owner =
        ownerAlias === undefined
          ? undefined
          : [source.derived.base, ...source.derived.joins].find((s) => s.alias === ownerAlias);
      return owner === undefined
        ? undefined
        : sourceMergedColumnType(owner, innerCol, lookupCols, columnTypeOf, depth + 1);
    }
    const visible = source.derived.select.filter((s) => !isMinted(s.alias));
    const item = visible[colIndex];
    return item === undefined
      ? undefined
      : inferMergedExpressionType(
          item.expression,
          source.derived,
          lookupCols,
          columnTypeOf,
          depth + 1,
        );
  }
  if (source.union !== undefined) {
    if (colIndex === -1) return undefined;
    let common: MergedJoinType | undefined;
    let hasUntypedNull = false;
    for (const member of source.union.blocks) {
      const visible = member.select.filter((s) => !isMinted(s.alias));
      const item = visible[colIndex];
      if (item === undefined) continue;
      if (isUntypedNullLiteral(item.expression)) {
        hasUntypedNull = true;
        continue;
      }
      const mt = inferMergedExpressionType(
        item.expression,
        member,
        lookupCols,
        columnTypeOf,
        depth + 1,
      );
      if (mt === undefined) return undefined;
      common = widenMergedJoinType(common, mt);
      if (common === undefined) return undefined;
    }
    return common !== undefined && hasUntypedNull ? { tag: common.tag } : common;
  }
  if (source.windowed !== undefined) {
    const windowSpecType = (win: WindowSpec): MergedJoinType | undefined => {
      if (
        win.name === "ROW_NUMBER" ||
        win.name === "RANK" ||
        win.name === "DENSE_RANK" ||
        win.name === "COUNT"
      ) {
        return { tag: "int8" };
      }
      if (win.name === "NTILE") return { tag: "int4" };
      if (win.name === "PERCENT_RANK" || win.name === "CUME_DIST") return { tag: "float8" };
      const argItem =
        win.argumentAlias === undefined
          ? undefined
          : source.windowed?.block.select.find((s) => s.alias === win.argumentAlias);
      const argType =
        argItem === undefined
          ? undefined
          : inferMergedExpressionType(
              argItem.expression,
              source.windowed?.block,
              lookupCols,
              columnTypeOf,
              depth + 1,
            );
      if (win.name === "SUM" || win.name === "AVG") {
        return inferAggregateMergedType(win.name, argType);
      }
      return argType === undefined ? undefined : { tag: argType.tag };
    };
    if (isMinted(columnName)) {
      const directWin = source.windowed.windows.find((w) => w.alias === columnName);
      if (directWin !== undefined) return windowSpecType(directWin);
      const directItem = source.windowed.block.select.find((s) => s.alias === columnName);
      return directItem === undefined
        ? undefined
        : inferMergedExpressionType(
            directItem.expression,
            source.windowed.block,
            lookupCols,
            columnTypeOf,
            depth + 1,
          );
    }
    if (colIndex === -1) return undefined;
    const visibleSelect = source.windowed.block.select.filter((s) => !isMinted(s.alias));
    if (colIndex < visibleSelect.length) {
      const item = visibleSelect[colIndex];
      return item === undefined
        ? undefined
        : inferMergedExpressionType(
            item.expression,
            source.windowed.block,
            lookupCols,
            columnTypeOf,
            depth + 1,
          );
    }
    const visibleWindows = source.windowed.windows.filter((w) => !isMinted(w.alias));
    const win = visibleWindows[colIndex - visibleSelect.length];
    return win === undefined ? undefined : windowSpecType(win);
  }
  if (source.recursive !== undefined) {
    if (colIndex === -1) return undefined;
    const visible = source.recursive.base.select.filter((s) => !isMinted(s.alias));
    const item = visible[colIndex];
    return item === undefined
      ? undefined
      : inferMergedExpressionType(
          item.expression,
          source.recursive.base,
          lookupCols,
          columnTypeOf,
          depth + 1,
        );
  }
  const physicalCol =
    source.columnAliases !== undefined && colIndex !== -1
      ? (sourceWildcardColumns(source, lookupCols)?.[colIndex] ?? columnName)
      : columnName;
  return columnTypeOf?.(source.table, physicalCol);
}

interface SourceColumnOwnership {
  /** Uncoerced unique owner alias (only when unqualified `col` IS bare `owner.col`). */
  readonly ownerOf: (column: string) => string | undefined;
  /** Coerced merged expression (e.g. `CAST(a.id AS bigint)`), when merged `col` is not bare. */
  readonly mergedExprOf: (column: string) => Expression | undefined;
  /** Current effective merged type of `col` (tracks coerced types across chained joins). */
  readonly typeOf: (column: string) => MergedJoinType | undefined;
  readonly ambiguous: ReadonlySet<string>;
  readonly known: ReadonlySet<string>;
  readonly allKnown: boolean;
}

function sourceColumnOwnership(
  base: TableSource,
  joins: readonly JoinPlan[],
  columnsOf?: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): SourceColumnOwnership | undefined {
  const lookupCols = columnsOf ?? ((): undefined => undefined);
  if (joins.length === 0) {
    if (isNoFromSource(base)) return undefined;
    const cols = sourceEffectiveColumns(base, lookupCols);
    const ambiguous = new Set<string>();
    const known = new Set<string>();
    if (cols !== undefined) {
      for (const col of cols) {
        const sep = col.indexOf(NUL);
        const name = sep > 0 ? col.slice(0, sep) : col;
        if (known.has(name)) ambiguous.add(name);
        else known.add(name);
      }
    }
    return {
      ownerOf: (column: string) => (ambiguous.has(column) ? undefined : base.alias),
      mergedExprOf: () => undefined,
      typeOf: (column: string) =>
        ambiguous.has(column)
          ? undefined
          : sourceMergedColumnType(base, column, lookupCols, columnTypeOf),
      ambiguous,
      known,
      allKnown: cols !== undefined,
    };
  }
  const baseCols = sourceEffectiveColumns(base, lookupCols);
  if (baseCols === undefined) return undefined;
  const ownerByColumn = new Map<string, string | null>();
  const mergedExprByColumn = new Map<string, Expression>();
  const typeByColumn = new Map<string, MergedJoinType | undefined>();
  const ambiguous = new Set<string>();
  const known = new Set<string>();
  const colExpr = (alias: string, col: string): Expression => {
    const node: Expression = { kind: "column", reference: `${alias}.${col}` };
    if (alias.includes(".") || col.includes(".")) {
      rememberIdentifierSource(node, [alias, col], [alias.includes("."), col.includes(".")]);
    }
    return node;
  };
  for (const col of baseCols) {
    const sep = col.indexOf(NUL);
    const name = sep > 0 ? col.slice(0, sep) : col;
    if (known.has(name)) {
      ownerByColumn.set(name, null);
      typeByColumn.set(name, undefined);
      ambiguous.add(name);
    } else {
      known.add(name);
      ownerByColumn.set(name, base.alias);
      typeByColumn.set(name, sourceMergedColumnType(base, name, lookupCols, columnTypeOf));
    }
  }
  for (const join of joins) {
    const rightCols = sourceEffectiveColumns(join, lookupCols);
    if (rightCols === undefined) return undefined;
    const rightCounts = new Map<string, number>();
    for (const col of rightCols) {
      const sep = col.indexOf(NUL);
      const name = sep > 0 ? col.slice(0, sep) : col;
      rightCounts.set(name, (rightCounts.get(name) ?? 0) + 1);
    }
    const mergedNames =
      join.using !== undefined
        ? new Set(join.using)
        : join.natural === true
          ? new Set([...rightCounts.keys()].filter((name) => known.has(name)))
          : new Set<string>();
    for (const [name, count] of rightCounts) {
      if (mergedNames.has(name) && count === 1 && !ambiguous.has(name)) {
        known.add(name);
        const leftType = typeByColumn.get(name);
        const rightType = sourceMergedColumnType(join, name, lookupCols, columnTypeOf);
        if (
          recordDeclaredTypes &&
          columnTypeOf === undefined &&
          (leftType === undefined || rightType === undefined)
        ) {
          // Defer merged-key ownership until bind time when either side's type depends on
          // catalog column metadata; otherwise parse-time grouping unification could rewrite
          // `a.id` to bare `id` before bind-time type widening discovers `b` owns `id`.
          ownerByColumn.set(name, null);
          mergedExprByColumn.delete(name);
          typeByColumn.set(name, undefined);
          continue;
        }
        const common = commonMergedJoinType(leftType, rightType);
        const leftOwnerAlias = ownerByColumn.get(name);
        const currentLeftExpr =
          mergedExprByColumn.get(name) ??
          (leftOwnerAlias !== undefined && leftOwnerAlias !== null
            ? colExpr(leftOwnerAlias, name)
            : undefined);
        if (join.full === true || (join.kind !== "inner" && join.kind !== "left")) {
          ownerByColumn.set(name, null);
          mergedExprByColumn.delete(name);
          typeByColumn.set(name, common ?? leftType ?? rightType);
        } else if (join.kind === "inner") {
          if (common !== undefined && !mergedTypesEqual(leftType, common)) {
            if (mergedTypesEqual(rightType, common)) {
              ownerByColumn.set(name, join.alias);
              mergedExprByColumn.delete(name);
              typeByColumn.set(name, rightType);
            } else {
              ownerByColumn.set(name, null);
              if (currentLeftExpr !== undefined) {
                mergedExprByColumn.set(name, castExprForMergedType(currentLeftExpr, common));
              }
              typeByColumn.set(name, common);
            }
          }
        } else {
          // LEFT USING/NATURAL (and mirrored RIGHT joins): coerce left to common type if needed.
          if (common !== undefined && !mergedTypesEqual(leftType, common)) {
            ownerByColumn.set(name, null);
            if (currentLeftExpr !== undefined) {
              mergedExprByColumn.set(name, castExprForMergedType(currentLeftExpr, common));
            }
            typeByColumn.set(name, common);
          }
        }
      } else {
        if (known.has(name) || count > 1) {
          ownerByColumn.set(name, null);
          mergedExprByColumn.delete(name);
          typeByColumn.set(name, undefined);
          ambiguous.add(name);
        } else {
          ownerByColumn.set(name, join.alias);
          typeByColumn.set(name, sourceMergedColumnType(join, name, lookupCols, columnTypeOf));
        }
        known.add(name);
      }
    }
  }
  return {
    ownerOf: (column: string) => ownerByColumn.get(column) ?? undefined,
    mergedExprOf: (column: string) => mergedExprByColumn.get(column),
    typeOf: (column: string) => typeByColumn.get(column),
    ambiguous,
    known,
    allKnown: true,
  };
}

function normalizeBlockGroupingExpr(
  expression: Expression,
  ownership: SourceColumnOwnership | undefined,
  sourceAliases: ReadonlySet<string>,
): Expression {
  if (ownership === undefined) return expression;
  if (expression.kind === "column") {
    const colParts = columnExprParts(expression);
    if (colParts === undefined) return expression;
    let qualifier = colParts.qualifier;
    if (qualifier === undefined) {
      const coerced = ownership.mergedExprOf(colParts.column);
      if (coerced !== undefined) {
        return normalizeBlockGroupingExpr(coerced, ownership, sourceAliases);
      }
      qualifier = ownership.ownerOf(colParts.column);
      if (qualifier === undefined) return expression;
    } else if (!sourceAliases.has(qualifier)) {
      return expression;
    }
    const normalized: Expression = {
      kind: "column",
      reference: `${qualifier}.${colParts.column}`,
    };
    if (qualifier.includes(".") || colParts.column.includes(".")) {
      rememberIdentifierSource(
        normalized,
        [qualifier, colParts.column],
        [qualifier.includes("."), colParts.column.includes(".")],
      );
    }
    return normalized;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") return expression;
  return mapChildExpressions(expression, (child) =>
    normalizeBlockGroupingExpr(child, ownership, sourceAliases),
  );
}

function validateGrouping(plan: CompiledQuery): void {
  const grouped =
    plan.groupBy.length > 0 ||
    plan.having.length > 0 ||
    plan.select.some((item) => hasAggregate(item.expression));
  if (!grouped) return;
  const singleAlias = plan.joins.length === 0 ? plan.base.alias : undefined;
  const groupExpressions = new Set<string>();
  for (const expression of plan.groupBy) {
    groupExpressions.add(encodeQueryIdentity(expression));
    if (singleAlias !== undefined) {
      groupExpressions.add(encodeQueryIdentity(normalizeGroupingExpr(expression, singleAlias)));
    }
  }
  for (const item of plan.select) {
    if (hasAggregate(item.expression)) continue;
    // A constant expression is the same for every group, as PostgreSQL allows. A full-text
    // node is never constant — MATCH(*) carries no column children before expansion, but it
    // reads every searchable column of its row.
    if (
      expressionColumns(item.expression).length === 0 &&
      !containsFtsExpression(item.expression)
    ) {
      continue;
    }
    if (!groupedExpression(item.expression, groupExpressions, singleAlias)) {
      throw new TypeError(`Selected column must appear in GROUP BY: ${item.alias}`);
    }
  }
  for (const predicate of plan.having) {
    for (const side of [predicate.left, predicate.right]) {
      if (hasAggregate(side) || expressionColumns(side).length === 0) continue;
      if (!groupedExpression(side, groupExpressions, singleAlias)) {
        throw new TypeError(
          "HAVING conditions must use aggregates, literals, or GROUP BY expressions",
        );
      }
    }
  }
  const forbiddenAggregates = [
    ...plan.joins.flatMap((join) => [
      join.left,
      join.right,
      ...(join.on === undefined ? [] : [join.on]),
    ]),
    ...plan.predicates.flatMap((predicate) => [predicate.left, predicate.right]),
    ...plan.groupBy,
  ];
  if (forbiddenAggregates.some(hasAggregate))
    throw new TypeError("Aggregate functions are not allowed in JOIN, WHERE, or GROUP BY");
}

/** The column references inside one expression; a subquery contributes none (its own scope). */
export function expressionColumnNames(expression: Expression): string[] {
  return expressionColumns(expression);
}

export function expressionColumns(expression: Expression): string[] {
  if (expression.kind === "column") return [expression.reference];
  // A subquery or EXISTS resolves inside its own scope before the enclosing block binds.
  return childExpressions(expression).flatMap(expressionColumns);
}

export function expressionAliases(expression: Expression): Set<string> {
  const aliases = new Set<string>();
  const visit = (node: Expression): void => {
    if (node.kind === "column") {
      const idSrc = identifierSource(node);
      if (idSrc !== undefined) {
        if (idSrc.parts.length >= 2 && idSrc.parts[0] !== undefined) aliases.add(idSrc.parts[0]);
      } else {
        const dot = node.reference.indexOf(".");
        if (dot !== -1) aliases.add(node.reference.slice(0, dot));
      }
      return;
    }
    for (const child of childExpressions(node)) visit(child);
  };
  visit(expression);
  return aliases;
}

export function comparable(value: unknown): unknown {
  if (value instanceof Date) return dateMilliseconds(value);
  if (isDateDomainValue(value)) {
    const external = externalSqlDomainValue(value);
    return typeof external === "string" ? Date.parse(`${external}T00:00:00.000Z`) : value;
  }
  return value;
}

/**
 * Resolves NULL placement for one order term. An omitted placement follows PostgreSQL: NULLS LAST
 * for ASC and NULLS FIRST for DESC. Returns undefined when neither side is NULL; otherwise the
 * signed placement is absolute, so direction negation must not apply to it. Two NULLs return 0
 * so comparison falls through to the next term.
 */
export function nullOrder(
  left: unknown,
  right: unknown,
  nulls: "first" | "last" | undefined,
  direction: "asc" | "desc",
): number | undefined {
  const leftNull = left === null || left === undefined;
  const rightNull = right === null || right === undefined;
  if (!leftNull && !rightNull) return undefined;
  if (leftNull && rightNull) return 0;
  const placement = nulls ?? (direction === "desc" ? "first" : "last");
  return (leftNull ? -1 : 1) * (placement === "first" ? 1 : -1);
}

/**
 * Orders two members of an ordered aggregate (STRING_AGG, JSON_ARRAYAGG) by their evaluated
 * ORDER BY keys, NULL placement first; both executors sort through this one comparison.
 */
export function compareAggregateOrder(
  orderBy: ReadonlyArray<{
    readonly direction: "asc" | "desc";
    readonly nulls?: "first" | "last" | undefined;
  }>,
  left: readonly unknown[],
  right: readonly unknown[],
): number {
  for (const [index, order] of orderBy.entries()) {
    const a = left[index];
    const b = right[index];
    const placed = nullOrder(a, b, order.nulls, order.direction);
    if (placed !== undefined && placed !== 0) return placed;
    const compared = compareValues(a, b);
    if (compared !== 0) return order.direction === "desc" ? -compared : compared;
  }
  return 0;
}

export function numeric(value: unknown): number {
  if (typeof value !== "number")
    throw new TypeError("Arithmetic and numeric aggregates require numbers");
  return value;
}

function sumNumericValues(values: readonly unknown[], integer: boolean): unknown {
  let total = values[0];
  if (total === undefined) return null;
  for (let index = 1; index < values.length; index += 1) {
    const value = values[index];
    const exact = exactNumericBinary("+", total, value);
    total = exact === undefined ? checkedSum(numeric(total), numeric(value), integer) : exact;
  }
  return total;
}

export function asQueryValue(value: unknown): QueryValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "string" ||
    value instanceof Date
  )
    return value;
  if (value === undefined) return null;
  throw new TypeError("Query produced an unsupported value");
}

function markExternalizationState(
  result: QueryResult,
  outputNeedsExternalization: boolean | undefined,
): QueryResult {
  if (outputNeedsExternalization === false) alreadyExternalResults.add(result);
  return result;
}

/** Removes internal domain tags only after every comparison, group, join, and sort is complete. */
export function externalizeQueryResult(result: QueryResult): QueryResult {
  if (alreadyExternalResults.has(result)) return result;
  let changed = false;
  const rows = new Array<DatabaseRow>(result.rows.length);
  for (let rowIndex = 0; rowIndex < result.rows.length; rowIndex += 1) {
    const row = result.rows[rowIndex] ?? {};
    let output = row;
    // Ordinary primitive results are already public values. Most queries never touch one of the
    // tagged PostgreSQL domains, so keep their row objects and avoid rebuilding a large result
    // set merely to discover that every value is unchanged.
    for (let position = 0; position < result.columns.length; position += 1) {
      const name = result.columns[position] ?? "";
      const value = row[name];
      if (
        value !== undefined &&
        !isSqlDomainValue(value) &&
        // A plain number in an exact NUMERIC column is a fallback such as COALESCE(amount, 0);
        // it renders as NUMERIC text so the column's boundary stays one representation.
        !(typeof value === "number" && result.columnDomains[position]?.kind === "numeric")
      ) {
        continue;
      }
      const external = asQueryValue(
        externalSqlDomainColumnValue(value, result.columnDomains[position]),
      );
      if (external === value) continue;
      if (output === row) output = { ...row };
      output[name] = external;
      changed = true;
    }
    rows[rowIndex] = output;
  }
  const externalized = changed
    ? { columns: [...result.columns], columnDomains: [...result.columnDomains], rows }
    : result;
  // Public TEXT is allowed to begin with the private tag prefix, so externalization is not
  // byte-idempotent. Record the boundary crossing: a wrapper such as executeQuery(query()) must
  // not interpret the now-public bytes a second time.
  alreadyExternalResults.add(externalized);
  return externalized;
}

/** Gives bare conflict-update columns the target-row meaning SQL assigns them. */
function rewriteUpsertExpression(
  expression: Expression,
  table: string,
  alias?: string,
): Expression {
  if (hasAggregate(expression)) {
    throw new TypeError("ON CONFLICT DO UPDATE expressions cannot contain aggregates");
  }
  const rewrite = (node: Expression): Expression => {
    if (node.kind === "column") {
      // next/'s lowering resolves the names itself (a bare one is ambiguous with EXCLUDED, 42702).
      if (recordDeclaredTypes) return node;
      const parts = node.reference.split(".");
      if (parts.length === 1) return { ...node, reference: `${table}.${node.reference}` };
      if (parts.length === 2 && parts[0]?.toUpperCase() === "EXCLUDED") {
        return { ...node, reference: `EXCLUDED.${parts[1] ?? ""}` };
      }
      if (
        parts.length === 2 &&
        (parts[0]?.toUpperCase() === table.toUpperCase() ||
          (alias !== undefined && parts[0] === alias))
      ) {
        return { ...node, reference: `${table}.${parts[1] ?? ""}` };
      }
      return node;
    }
    if (
      node.kind === "subquery" ||
      node.kind === "exists" ||
      node.kind === "window" ||
      node.kind === "fts" ||
      node.kind === "wildcard"
    ) {
      throw new TypeError(
        "ON CONFLICT DO UPDATE expressions use target and EXCLUDED scalar values only",
      );
    }
    return mapChildExpressions(node, rewrite);
  };
  return rewrite(expression);
}

/** A recursive CTE whose query is being parsed. */
interface RecursiveCandidate {
  readonly name: string;
  /** Null when a WITH inside the query declared the name again. */
  readonly reference: string | null;
  /** How often the query named the CTE so far (next/ only). */
  references?: number;
  readonly outer?: RecursiveCandidate | undefined;
}

interface OverClause {
  partitionBy: Expression[];
  orderBy: Array<{ expression: Expression; direction: "asc" | "desc"; nulls?: "first" | "last" }>;
  frame?: WindowFrame;
}

const LIKE_OPERATORS: ReadonlyMap<string, PredicateOperator> = new Map([
  ["~~", "LIKE"],
  ["!~~", "NOT LIKE"],
  ["~~*", "ILIKE"],
  ["!~~*", "NOT ILIKE"],
]);

/** A block's LIMIT, OFFSET and FETCH FIRST. */
interface BlockTail {
  limit?: number;
  limitParameter?: number;
  limitWithTies?: boolean;
  offset?: number;
  offsetParameter?: number;
}

class Parser {
  /** The statement text the tokens came from, for the clauses stored verbatim (CHECK bodies). */
  readonly text: string;
  #index = 0;
  #derivedSequence = 0;
  /** Placeholders seen so far: positional `?` count, and the highest `$n` number. */
  #positionalParameters = 0;
  #highestNumberedParameter = 0;
  /**
   * Set while a set-operation member's SELECT parses. The member leaves a trailing ORDER BY,
   * LIMIT, OFFSET, or FETCH unparsed: PostgreSQL applies that tail to the whole compound, and a
   * member that swallowed it would resolve the ordering against its own select list instead.
   */
  #compoundMember = false;

  /** How many SELECTs were parsed, those inside others included. */
  selectBlocks = 0;
  /** Set when the statement names CURRENT_DATE, CURRENT_TIMESTAMP, or LOCALTIME. */
  usesStatementDatetime = false;
  /** Set when the statement names NEXTVAL or CURRVAL. */
  usesSequenceCalls = false;
  /**
   * The strongest row lock a `FOR UPDATE | NO KEY UPDATE | SHARE | KEY SHARE` clause asks for
   * over a real source, anywhere in the statement (PostgreSQL refuses it in a read-only
   * transaction, naming the strongest). Locks are otherwise ignored.
   */
  rowLocking: RowLocking | undefined;
  /** Set when the statement names a volatile scalar function. */
  usesVolatileFunctions = false;

  /** Total parameter slots the statement expects; 0 when it has no placeholders. */
  get parameterCount(): number {
    return Math.max(this.#positionalParameters, this.#highestNumberedParameter);
  }
  /** Shared with the assembly helpers so parser plans and builder plans number sources alike. */
  readonly nextDerivedSequence = (): number => {
    this.#derivedSequence += 1;
    return this.#derivedSequence;
  };
  /** CTEs planned in this query scope; nested declarations are isolated with their body. */
  rowLockingCtes: CompiledQuery[] = [];
  readonly #cteRefCounts = new WeakMap<CompiledQuery, number>();
  readonly #cteReads = new WeakMap<CompiledQuery, CteReads>();
  readonly #ctes = new Map<string, CompiledQuery>();
  readonly #cteReferences = new WeakSet<CompiledQuery>();
  /** The volatile CTEs, by the query `#ctes` or `#recursiveCtes` holds (next/ only). */
  readonly #sharedCtes = new WeakMap<CompiledQuery, SharedCte>();
  /** Whether the CTE query being parsed called a volatile function so far. */
  #volatileCte = false;
  /** Named windows of the block being parsed: `WINDOW w AS (...)`, referenced by `OVER w`. */
  #namedWindows = new Map<string, { start: number; end: number }>();
  readonly #recursiveCtes = new Map<string, RecursiveCte>();
  readonly #recursiveUses = new Set<string>();
  /** The recursive CTE whose query is being parsed; `outer` is the one around it (next/ only). */
  #recursiveCandidate: RecursiveCandidate | undefined;
  #hasInvalidNumericTarget = false;
  #declarationScopes?: Map<object, readonly CompiledQuery[]>;
  #expressionDepth = 0;
  readonly #cteCloneBudget: CloneBudget = { remaining: MAX_CLONED_AST_NODES };

  #checkExpressionDepth(
    token: Token,
    depth = this.#expressionDepth,
    limit = MAX_SQL_NESTING_DEPTH,
  ): void {
    if (depth > limit) {
      throw new SqlCompileError(
        `SQL nesting cannot exceed ${String(limit)} levels`,
        token.start,
        Math.max(1, token.end - token.start),
      );
    }
  }

  constructor(
    private readonly tokens: Token[],
    text = "",
    private readonly parsingTypeModifiers = false,
    private readonly legacy?: LegacyParseHooks,
  ) {
    this.text = text;
  }

  #withClause(): CompiledQuery[] {
    if (!this.#isKeyword("WITH")) return [];
    const declarations: CompiledQuery[] = [];
    this.#keyword("WITH");
    let recursive = false;
    if (this.#isKeyword("RECURSIVE")) {
      this.#keyword("RECURSIVE");
      recursive = true;
    }
    const seen = new Set<string>();
    for (;;) {
      const name = this.#identifier();
      if (seen.has(name)) {
        throw new TypeError(`Duplicate CTE name: ${name}`);
      }
      seen.add(name);
      // `WITH months(month) AS (…)`: the CTE names its own output columns, whatever the block
      // inside called them. A recursive CTE takes the names before its step member parses,
      // because the step refers to the working set by these names and not by the base's.
      const columns = this.#cteColumnList();
      this.#keyword("AS");
      // [NOT] MATERIALIZED is PostgreSQL's planner hint; it changes no rows, but which errors are
      // raised. PostgreSQL ignores NOT MATERIALIZED on a CTE that calls a volatile function.
      const reads: CteReads = { whole: this.#isKeyword("MATERIALIZED") };
      let inlined = false;
      if (this.#isKeyword("NOT")) {
        inlined = true;
        this.#keyword("NOT");
        this.#keyword("MATERIALIZED");
      } else if (this.#isKeyword("MATERIALIZED")) {
        this.#keyword("MATERIALIZED");
      }
      this.#expectPunctuation("(");
      const outerLocking = this.rowLocking;
      const outerCtes = this.rowLockingCtes;
      const outerVolatile = this.#volatileCte;
      this.#volatileCte = false;
      this.rowLocking = undefined;
      this.rowLockingCtes = [];
      if (recursive) {
        this.#ctes.delete(name);
        this.#recursiveCte(name, columns);
      } else {
        // Non-recursive CTEs are not in scope inside their own body, so references to the same
        // name resolve to an outer CTE or underlying base table (or fail as unknown relation).
        const block = this.#queryExpression("(cte)");
        this.#expectPunctuation(")");
        if (columns !== undefined) renameBlockOutputs(block, columns, withQuery(name));
        this.#recursiveCtes.delete(name);
        this.#ctes.set(name, block);
        if (recordDeclaredTypes && !inlined) this.#cteReads.set(block, reads);
      }
      // A WITH inside a recursive CTE's query may declare that CTE's own name again.
      if (recordDeclaredTypes && this.#recursiveCandidate !== undefined)
        this.#recursiveCandidate = { name, reference: null, outer: this.#recursiveCandidate };
      const recursiveBody = this.#recursiveCtes.get(name);
      const body = this.#ctes.get(name) ?? recursiveBody?.base;
      if (body !== undefined) {
        // Retain both members under the declaration's external reference count. Its
        // self-reference alone does not plan it; an unused sibling's reference does.
        if (recursiveBody !== undefined)
          this.rowLockingCtes.push(
            withRowLock(recursiveBody.step, expandRowLockCteViews(recursiveBody.step)),
          );
        withRowLockCtes(body, this.rowLockingCtes);
        withRowLock(body, expandRowLockCteViews(body));
        declarations.push(body);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- Parsing the query sets it.
        if (this.#volatileCte && recordDeclaredTypes)
          this.#sharedCtes.set(body, {
            name: mint("shared cte", ++sharedCtes, name),
            body:
              recursiveBody === undefined || this.#ctes.has(name)
                ? body
                : wholeSourceBlock({
                    table: mint("recursive source", this.nextDerivedSequence(), name),
                    alias: name,
                    recursive: recursiveBody,
                  }),
          });
      }
      // The rows of a volatile CTE are the same for every reader, so its readers are not volatile.
      this.#volatileCte = outerVolatile;
      this.rowLocking = outerLocking;
      this.rowLockingCtes = outerCtes;
      if (!this.#punctuation(",")) break;
    }
    return declarations;
  }

  /** PG skips a SELECT CTE only at refcount zero, even when its referrer is unused. */
  #recordRowLockCtes(declarations: readonly CompiledQuery[], query: CompiledQuery): void {
    for (const body of declarations)
      if ((this.#cteRefCounts.get(body) ?? 0) > 0) this.rowLockingCtes.push(body);
    if (recordDeclaredTypes && declarations.length > 0) {
      retainCatalogDeclarations(query);
      const scopes = (this.#declarationScopes ??= new Map());
      const inner = scopes.get(query);
      scopes.set(query, inner === undefined ? declarations : [...declarations, ...inner]);
    }
  }

  /** A deferred cast error or unused CTE must still be bound against the catalog so normal
   * binding, including missing relations (42P01) and earlier expressions, runs before execution. */
  #publishDeclarations(query: object): void {
    const ordered = this.#hasInvalidNumericTarget;
    if (ordered) requireTypeAnalysis(query);
    const scopes = this.#declarationScopes;
    if (scopes === undefined) return;
    let hasAnyUnused = false;
    for (const [, declarations] of scopes) {
      if (declarations.some((body) => (this.#cteRefCounts.get(body) ?? 0) === 0)) {
        hasAnyUnused = true;
        break;
      }
    }
    if ((ordered || hasAnyUnused) && !scopes.has(query)) {
      retainCatalogDeclarations(query);
      scopes.set(query, []);
    }
    for (const [block, declarations] of scopes) {
      if (ordered) requireTypeAnalysis(block);
      const hasUnused = declarations.some((body) => (this.#cteRefCounts.get(body) ?? 0) === 0);
      rememberCatalogDeclarations(
        block,
        () =>
          declarations
            .filter((body) => ordered || (this.#cteRefCounts.get(body) ?? 0) === 0)
            .map((body) => {
              const recursive = [...this.#recursiveCtes].find(([, value]) => value.base === body);
              if (ordered) {
                requireTypeAnalysis(body);
                if (recursive !== undefined) requireTypeAnalysis(recursive[1].step);
              }
              return recursive
                ? {
                    table: mint("catalog recursive", recursive[0]),
                    alias: mint("catalog alias"),
                    recursive: recursive[1],
                  }
                : { table: mint("catalog subquery"), alias: mint("catalog alias"), derived: body };
            }),
        ordered || hasUnused || (hasAnyUnused && block === query),
      );
    }
  }

  /** The optional `(a, b, c)` between a CTE's name and its AS. */
  #cteColumnList(): string[] | undefined {
    if (!this.#punctuation("(")) return undefined;
    const columns: string[] = [];
    for (;;) {
      columns.push(this.#identifier());
      if (!this.#punctuation(",")) break;
    }
    this.#expectPunctuation(")");
    if (columns.length === 0) throw new TypeError("A CTE column list cannot be empty");
    return columns;
  }

  /**
   * A statement opening with WITH: the CTEs parse first, and a following INSERT/UPDATE/DELETE
   * becomes a mutation whose subqueries see them. Returns undefined for a plain WITH ... SELECT,
   * which the caller routes through the query pipeline.
   */
  parseStatementWithCtes(): CompiledStatement | undefined {
    const declarations = this.#withClause();
    const token = this.#peek();
    const keyword =
      token.kind === "identifier" && token.quoted !== true ? token.text.toUpperCase() : "";
    if (keyword === "INSERT" || keyword === "UPDATE" || keyword === "DELETE")
      return this.parseMutation(keyword, declarations);
    return undefined;
  }

  parse(sql: string): CompiledQuery {
    const declarations = this.#withClause();
    const plan = this.#queryExpression(sql);
    this.#take("eof");
    this.#recordRowLockCtes(declarations, plan);
    this.#publishDeclarations(plan);
    return plan;
  }

  /**
   * A whole query expression: INTERSECT terms combined by UNION and EXCEPT. Every context that
   * takes one — the statement itself, a derived table, a CTE body, a parenthesized member —
   * parses through here, so set operations nest wherever the standard allows (E071-06).
   */
  #queryExpression(sql: string): CompiledQuery {
    if (this.#isKeyword("WITH")) {
      // T122: a nested WITH belongs to its own query expression only, so the outer names are
      // restored afterwards and an inner CTE cannot leak out of the subquery that declared it.
      const outer = new Map(this.#ctes);
      const outerRecursive = new Map(this.#recursiveCtes);
      const outerCandidate = this.#recursiveCandidate;
      try {
        const declarations = this.#withClause();
        const plan = this.#queryExpression(sql);
        this.#recordRowLockCtes(declarations, plan);
        return plan;
      } finally {
        this.#ctes.clear();
        for (const [name, block] of outer) this.#ctes.set(name, block);
        this.#recursiveCtes.clear();
        for (const [name, cte] of outerRecursive) this.#recursiveCtes.set(name, cte);
        this.#recursiveCandidate = outerCandidate;
      }
    }
    // INTERSECT binds tighter than UNION and EXCEPT, matching PostgreSQL.
    const firstTerm = this.#setTerm(sql, false);
    let plan = firstTerm.block;
    if (this.#isKeyword("UNION") || this.#isKeyword("EXCEPT")) {
      const members = [firstTerm];
      const ops: SetOperator[] = [];
      while (this.#isKeyword("UNION") || this.#isKeyword("EXCEPT")) {
        if (this.#isKeyword("UNION")) {
          this.#keyword("UNION");
          if (this.#isKeyword("ALL")) {
            this.#keyword("ALL");
            ops.push("union all");
          } else ops.push("union");
        } else {
          this.#keyword("EXCEPT");
          if (this.#isKeyword("ALL")) {
            this.#keyword("ALL");
            ops.push("except all");
          } else ops.push("except");
        }
        members.push(this.#setTerm("(union member)", true));
      }
      // PostgreSQL assigns a trailing ORDER BY or LIMIT to the whole compound, so every member
      // after the first parsed without one and the tail is still unparsed here.
      plan = this.#compoundBlock(sql, members, ops, this.#compoundTail());
    } else if (firstTerm.values === true && !firstTerm.parenthesized) {
      // A bare VALUES list desugars into a UNION ALL of one-row selects; a trailing ORDER BY
      // or LIMIT applies to that compound, with ordinals resolving against the row shape.
      const tail = this.#compoundTail();
      if (tail.orderBy.length > 0 || blockHasRowWindow(tail)) {
        const union = plan.base.union;
        plan =
          union === undefined
            ? compoundSelectBlock(sql, [plan], [], tail, this.nextDerivedSequence)
            : compoundSelectBlock(sql, union.blocks, union.ops, tail, this.nextDerivedSequence);
        if (union?.values === true) plan.base.union = union;
      }
    }
    return plan;
  }

  /** The clauses that close a query expression: ORDER BY, then LIMIT/OFFSET or OFFSET/FETCH. */
  #compoundTail(): SelectTail {
    const tail = { orderBy: this.#orderByClause(), ...this.#tailClauses() };
    this.#lockingClause(true);
    return tail;
  }

  /**
   * One UNION/EXCEPT term: a member, or an INTERSECT chain of members. `member` marks a term
   * that follows a set operator, whose trailing clauses belong to the enclosing compound; the
   * first term of a statement parses its own tail, which is where a lone INTERSECT chain's
   * ORDER BY lands.
   */
  #setTerm(
    sql: string,
    member: boolean,
  ): { block: CompiledQuery; parenthesized: boolean; values?: true } {
    const first = this.#unionMember(sql, member);
    if (!this.#isKeyword("INTERSECT")) return first;
    const members = [first];
    const ops: SetOperator[] = [];
    while (this.#isKeyword("INTERSECT")) {
      this.#keyword("INTERSECT");
      if (this.#isKeyword("ALL")) {
        this.#keyword("ALL");
        ops.push("intersect all");
      } else ops.push("intersect");
      members.push(this.#unionMember("(intersect member)", true));
    }
    const tail: SelectTail = member ? { orderBy: [] } : this.#compoundTail();
    return { block: this.#compoundBlock(sql, members, ops, tail), parenthesized: false };
  }

  #compoundBlock(
    sql: string,
    members: ReadonlyArray<{ block: CompiledQuery; parenthesized: boolean }>,
    ops: SetOperator[],
    tail: SelectTail,
  ): CompiledQuery {
    // Only the first member can have parsed a tail of its own (later members skip theirs), and
    // a member-level ORDER BY or LIMIT is legal only inside parentheses.
    for (const member of members) {
      if (
        !member.parenthesized &&
        (member.block.orderBy.length > 0 || blockHasRowWindow(member.block))
      ) {
        throw new TypeError("ORDER BY or LIMIT in a UNION member requires parentheses");
      }
    }
    return compoundSelectBlock(
      sql,
      members.map((member) => member.block),
      ops,
      tail,
      this.nextDerivedSequence,
    );
  }

  /** CREATE [UNIQUE] INDEX name ON table(column [ASC|DESC], ...). */
  parseCreateIndex(): CompiledStatement {
    this.#keyword("CREATE");
    const unique = this.#isKeyword("UNIQUE");
    if (unique) this.#keyword("UNIQUE");
    this.#keyword("INDEX");
    const ifNotExists = this.#ifClause("NOT", "EXISTS");
    const index = this.#identifier();
    this.#keyword("ON");
    const table = this.#identifier();
    this.#expectPunctuation("(");
    const columns: Array<{ name: string; direction: "asc" | "desc" }> = [];
    do {
      if (columns.length > 0) this.#expectPunctuation(",");
      const name = this.#identifier();
      let direction: "asc" | "desc" = "asc";
      if (this.#isKeyword("ASC")) this.#keyword("ASC");
      else if (this.#isKeyword("DESC")) {
        this.#keyword("DESC");
        direction = "desc";
      }
      columns.push({ name, direction });
    } while (this.#symbolAhead(","));
    this.#expectPunctuation(")");
    this.#take("eof");
    return {
      kind: "create-index",
      index,
      table,
      columns,
      ...(unique ? { unique: true } : {}),
      ...(ifNotExists ? { ifNotExists: true } : {}),
    };
  }

  /**
   * CREATE TABLE name (col TYPE [PRIMARY KEY | UNIQUE] [NOT NULL | NULL], ...). Standard type
   * names map onto the engine's four logical types. Integer spellings retain an exact-domain
   * catalog guard; exact NUMERIC/DECIMAL is rejected until it has a distinct physical type.
   */
  parseCreateTable(): CompiledStatement {
    this.#keyword("CREATE");
    this.#keyword("TABLE");
    const ifNotExists = this.#ifClause("NOT", "EXISTS");
    const tableToken = this.#peek();
    const tableQuoted = tableToken.quoted === true;
    const table = this.#identifier();
    if (this.#isKeyword("AS")) {
      // T172: CREATE TABLE name AS SELECT ... takes its columns from the query's own schema.
      this.#keyword("AS");
      const query = this.#queryExpression("(create table as)");
      this.#take("eof");
      this.#publishDeclarations(query);
      return {
        kind: "create-table-as",
        table,
        query,
        ...(ifNotExists ? { ifNotExists: true } : {}),
      };
    }
    this.#expectPunctuation("(");
    const columns: Array<{
      name: string;
      type: SqlColumnType;
      integer?: true;
      sqlDomain?: SqlDomain;
      nullable?: boolean;
      defaultValue?: ColumnDefault;
      generatedValue?: ColumnGenerated;
    }> = [];
    const columnQuoted: boolean[] = [];
    const checks: Array<{ name: string; sql: string }> = [];
    const foreignKeys: ForeignKeyDefinition[] = [];
    const uniqueConstraints: UniqueConstraintDefinition[] = [];
    let primaryKey: string[] | undefined;
    const constraintColumns = (): string[] => {
      this.#expectPunctuation("(");
      const names: string[] = [];
      for (;;) {
        names.push(this.#identifier());
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
      if (new Set(names).size !== names.length) {
        throw new TypeError("Constraint columns must be unique");
      }
      return names;
    };
    for (;;) {
      if (
        this.#isKeyword("CONSTRAINT") ||
        this.#isKeyword("CHECK") ||
        this.#isKeyword("FOREIGN") ||
        this.#isKeyword("PRIMARY") ||
        this.#isKeyword("UNIQUE")
      ) {
        // A table-level constraint, named or not.
        let constraintName: string | undefined;
        if (this.#isKeyword("CONSTRAINT")) {
          this.#keyword("CONSTRAINT");
          constraintName = this.#identifier();
        }
        if (this.#isKeyword("FOREIGN")) {
          this.#keyword("FOREIGN");
          this.#keyword("KEY");
          const names = constraintColumns();
          foreignKeys.push(
            this.#references(constraintName ?? `${table}_${names.join("_")}_fkey`, names),
          );
          if (!this.#punctuation(",")) break;
          continue;
        }
        if (this.#isKeyword("PRIMARY")) {
          this.#keyword("PRIMARY");
          this.#keyword("KEY");
          if (primaryKey !== undefined) throw new TypeError("CREATE TABLE has two PRIMARY KEYs");
          primaryKey = constraintColumns();
          if (!this.#punctuation(",")) break;
          continue;
        }
        if (this.#isKeyword("UNIQUE")) {
          this.#keyword("UNIQUE");
          const names = constraintColumns();
          uniqueConstraints.push({
            name: constraintName ?? `${table}_${names.join("_")}_key`,
            columns: names,
          });
          if (!this.#punctuation(",")) break;
          continue;
        }
        if (!this.#isKeyword("CHECK")) {
          throw new TypeError("Expected PRIMARY KEY, UNIQUE, CHECK, or FOREIGN KEY");
        }
        checks.push(
          this.#checkConstraint(constraintName ?? `${table}_check_${String(checks.length + 1)}`),
        );
        if (!this.#punctuation(",")) break;
        continue;
      }
      const colToken = this.#peek();
      const name = this.#identifier();
      columnQuoted.push(colToken.quoted === true);
      const parsedColumnType = this.#columnType();
      const { serial, ...columnType } = parsedColumnType;
      const columnIsUnboundedVarchar = unboundedVarcharNodes.has(parsedColumnType);
      let nullable = serial !== true;
      let defaultValue: ColumnDefault | undefined =
        serial === true ? { kind: "autoincrement" } : undefined;
      let generatedValue: ColumnGenerated | undefined;
      let identityDeclared = false,
        explicitNull = false;
      for (;;) {
        if (this.#isKeyword("DEFAULT")) {
          if (recordDeclaredTypes && (identityDeclared || serial === true))
            throw new TypeError(`Conflicting identity declarations for column ${name}`);
          // PostgreSQL-compatible variable-free scalar expression, retained in the catalog.
          this.#keyword("DEFAULT");
          defaultValue = this.#columnDefault(columnType);
          continue;
        }
        if (this.#isKeyword("GENERATED")) {
          const identity = this.#identityClause();
          if (identity) {
            if (
              recordDeclaredTypes &&
              (defaultValue !== undefined || generatedValue !== undefined || explicitNull)
            )
              throw new TypeError(`Conflicting identity declarations for column ${name}`);
            identityDeclared = true;
            // GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY: PostgreSQL's identity column, the
            // same auto-increment default a SERIAL column carries.
            if (
              !recordDeclaredTypes &&
              (columnType.type !== "number" || columnType.integer !== true)
            ) {
              throw new TypeError(`Identity column ${name} must be an integer type`);
            }
            defaultValue = { kind: "autoincrement" };
            if (recordDeclaredTypes && identity.mode === "always")
              rememberAlwaysIdentity(defaultValue);
            if (recordDeclaredTypes && identity.optionsText !== undefined)
              rememberIdentityOptionsText(defaultValue, identity.optionsText);
            nullable = false;
            continue;
          }
          if (recordDeclaredTypes && identityDeclared)
            throw new TypeError(`Conflicting identity declarations for column ${name}`);
          generatedValue = this.#generatedColumn();
          continue;
        }
        if (this.#isKeyword("AUTOINCREMENT")) {
          if (recordDeclaredTypes && identityDeclared)
            throw new TypeError(`Conflicting identity declarations for column ${name}`);
          // SQLite's spelling, after PRIMARY KEY.
          this.#keyword("AUTOINCREMENT");
          if (columnType.type !== "number" || columnType.integer !== true) {
            throw new TypeError(`AUTOINCREMENT column ${name} must be an integer type`);
          }
          defaultValue = { kind: "autoincrement" };
          nullable = false;
          continue;
        }
        if (this.#isKeyword("CONSTRAINT")) {
          // `CONSTRAINT name` before a column constraint names a CHECK or FOREIGN KEY; the
          // name of a PRIMARY KEY, UNIQUE, or NOT NULL constraint is informational here.
          this.#keyword("CONSTRAINT");
          const constraintName = this.#identifier();
          if (this.#isKeyword("CHECK")) {
            checks.push(this.#checkConstraint(constraintName));
            continue;
          }
          if (this.#isKeyword("REFERENCES")) {
            foreignKeys.push(this.#references(constraintName, [name]));
            continue;
          }
          if (
            this.#isKeyword("PRIMARY") ||
            this.#isKeyword("UNIQUE") ||
            this.#isKeyword("NOT") ||
            this.#isKeyword("NULL")
          ) {
            continue;
          }
          throw new TypeError(`Expected a constraint after CONSTRAINT ${constraintName}`);
        }
        if (this.#isKeyword("CHECK")) {
          checks.push(this.#checkConstraint(`${table}_${name}_check`));
          continue;
        }
        if (this.#isKeyword("REFERENCES")) {
          foreignKeys.push(this.#references(`${table}_${name}_fkey`, [name]));
          continue;
        }
        if (this.#isKeyword("PRIMARY") || this.#isKeyword("UNIQUE")) {
          if (this.#isKeyword("PRIMARY")) {
            this.#keyword("PRIMARY");
            this.#keyword("KEY");
            if (primaryKey !== undefined) throw new TypeError("CREATE TABLE has two PRIMARY KEYs");
            primaryKey = [name];
            nullable = false;
          } else {
            this.#keyword("UNIQUE");
            uniqueConstraints.push({ name: `${table}_${name}_key`, columns: [name] });
          }
          continue;
        }
        if (this.#isKeyword("NOT")) {
          this.#keyword("NOT");
          const token = this.#peek();
          if (token.kind !== "identifier" || token.text.toUpperCase() !== "NULL") {
            throw new TypeError(`Expected NULL after NOT, found ${token.text || "end of input"}`);
          }
          this.#identifier();
          nullable = false;
          continue;
        }
        if (this.#isKeyword("NULL")) {
          this.#keyword("NULL");
          if (recordDeclaredTypes && (identityDeclared || serial === true))
            throw new TypeError(`Conflicting identity declarations for column ${name}`);
          explicitNull = true;
          nullable = true;
          continue;
        }
        break;
      }
      const colEntry = {
        name,
        ...columnType,
        ...(nullable ? { nullable: true } : {}),
        ...(defaultValue === undefined ? {} : { defaultValue }),
        ...(generatedValue === undefined ? {} : { generatedValue }),
      };
      if (columnIsUnboundedVarchar) unboundedVarcharNodes.add(colEntry);
      columns.push(colEntry);
      if (!this.#punctuation(",")) break;
    }
    this.#expectPunctuation(")");
    this.#take("eof");
    if (new Set(columns.map((column) => column.name)).size !== columns.length) {
      throw new TypeError("CREATE TABLE column names must be unique");
    }
    const declared = new Set(columns.map((column) => column.name));
    for (const name of [
      ...(primaryKey ?? []),
      ...uniqueConstraints.flatMap((key) => key.columns),
    ]) {
      if (!declared.has(name)) throw new TypeError(`Constraint column is not declared: ${name}`);
    }
    for (const check of checks) {
      for (const reference of expressionColumnNames(
        compileCheckExpressionInternal(check.sql, check.name, this.legacy),
      )) {
        const column = reference.split(".").at(-1) ?? reference;
        if (!declared.has(column)) {
          throw new TypeError(
            `CHECK ${check.name} refers to a column this table has no: ${column}`,
          );
        }
      }
    }
    for (const column of columns) {
      if (column.defaultValue !== undefined && column.generatedValue !== undefined) {
        throw new TypeError(`Generated column ${column.name} cannot also have a DEFAULT`);
      }
      if (column.generatedValue === undefined) continue;
      const expression = compileCheckExpressionInternal(
        column.generatedValue.sql,
        `generated ${table}.${column.name}`,
        this.legacy,
      );
      const exactNames = (node: Expression): string[] =>
        node.kind === "column"
          ? [
              identifierSource(node)?.parts.at(-1) ??
                node.reference.split(".").at(-1) ??
                node.reference,
            ]
          : childExpressions(node).flatMap(exactNames);
      const references = recordDeclaredTypes
        ? exactNames(expression)
        : expressionColumnNames(expression).map(
            (reference) => reference.split(".").at(-1) ?? reference,
          );
      for (const referencedName of references) {
        const referenced = columns.find(({ name }) => name === referencedName);
        if (referenced === undefined) {
          throw new TypeError(
            `Generated column ${column.name} refers to a column this table has no: ${referencedName}`,
          );
        }
        if (referenced === column || referenced.generatedValue !== undefined) {
          throw new TypeError(
            `Generated column ${column.name} cannot reference a generated column: ${referencedName}`,
          );
        }
      }
    }
    // With no PRIMARY KEY, the first UNIQUE constraint on one NOT NULL column is the row key; the
    // others remain independently enforced secondary keys. A key takes no NULL, and PostgreSQL's
    // UNIQUE takes any number, so a nullable column is no key. The 0.x engine keeps its released
    // behavior: its first UNIQUE constraint, if it has one column, is the key and refuses NULL.
    const promoted =
      primaryKey !== undefined
        ? -1
        : recordDeclaredTypes
          ? uniqueConstraints.findIndex(
              (constraint) =>
                constraint.columns.length === 1 &&
                columns.find(({ name }) => name === constraint.columns[0])?.nullable !== true,
            )
          : uniqueConstraints[0]?.columns.length === 1
            ? 0
            : -1;
    const promotedUnique = promoted < 0 ? undefined : uniqueConstraints.splice(promoted, 1)[0];
    const uniqueKey = primaryKey?.length === 1 ? primaryKey[0] : promotedUnique?.columns[0];
    const primaryNames = new Set(primaryKey ?? []);
    const created: CompiledStatement = {
      kind: "create-table",
      table,
      columns: columns.map((column) => {
        if (column.name === uniqueKey || primaryNames.has(column.name)) {
          const updated = { ...column, nullable: false };
          if (unboundedVarcharNodes.has(column)) unboundedVarcharNodes.add(updated);
          return updated;
        }
        return column;
      }),
      ...(uniqueKey === undefined ? {} : { uniqueKey }),
      ...(primaryKey === undefined || primaryKey.length < 2
        ? {}
        : { compositePrimaryKey: primaryKey }),
      ...(uniqueConstraints.length === 0 ? {} : { uniqueConstraints }),
      ...(checks.length === 0 ? {} : { checks }),
      ...(foreignKeys.length === 0 ? {} : { foreignKeys }),
      ...(ifNotExists ? { ifNotExists: true } : {}),
    };
    if (recordDeclaredTypes) {
      rememberIdentifierSource(
        created,
        [table, ...columns.map((column) => column.name)],
        [tableQuoted, ...columnQuoted],
      );
    }
    return created;
  }

  /**
   * `REFERENCES parent(column) [ON DELETE action] [ON UPDATE CASCADE] [NOT ENFORCED]` (E141-04,
   * T191). A reference always follows its parent's rekey, so `ON UPDATE CASCADE` states what
   * happens anyway and every other `ON UPDATE` action is refused on the shipped path.
   * Native capture retains all explicit actions outside the published DTO, and records
   * omitted ON UPDATE as the product's follow behavior.
   * `NOT ENFORCED` keeps the relationship without requiring the parent row to exist, the way
   * `enforced: false` does in the schema API.
   */
  #references(name: string, columns: string[]): ForeignKeyDefinition {
    this.#keyword("REFERENCES");
    const parentTable = this.#identifier();
    let parentColumns: string[] | undefined;
    if (this.#punctuation("(")) {
      parentColumns = [];
      for (;;) {
        parentColumns.push(this.#identifier());
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
    }
    if (parentColumns !== undefined && parentColumns.length !== columns.length) {
      throw new TypeError("FOREIGN KEY and REFERENCES must name the same number of columns");
    }
    let onDelete: ForeignKeyDefinition["onDelete"] = "restrict";
    const nativeActions:
      | {
          onDelete: ReferentialSourceAction;
          onUpdate: ForeignKeyActionSource["onUpdate"];
        }
      | undefined = recordDeclaredTypes ? { onDelete: "no action", onUpdate: "follow" } : undefined;
    let seenDelete = false,
      seenUpdate = false;
    let enforced = true;
    for (;;) {
      if (this.#isKeyword("ON")) {
        this.#keyword("ON");
        const event = this.#isKeyword("DELETE") ? "delete" : "update";
        this.#keyword(event === "delete" ? "DELETE" : "UPDATE");
        if (recordDeclaredTypes && (event === "delete" ? seenDelete : seenUpdate))
          throw new TypeError(`Multiple ON ${event.toUpperCase()} clauses are not allowed`);
        if (event === "delete") seenDelete = true;
        else seenUpdate = true;
        if (event === "update" && !recordDeclaredTypes) {
          if (!this.#isKeyword("CASCADE")) {
            const action = this.#referentialAction();
            throw new TypeError(
              `ON UPDATE ${action === "restrict" || action === "no action" ? "RESTRICT / NO ACTION" : action.toUpperCase()} is not supported: a rekey always moves its references (use ON UPDATE CASCADE or omit the clause)`,
            );
          }
          this.#keyword("CASCADE");
          continue;
        }
        const action = this.#referentialAction();
        if (event === "update") {
          if (nativeActions) nativeActions.onUpdate = action;
        } else {
          if (nativeActions) nativeActions.onDelete = action;
          onDelete = action === "no action" || action === "set default" ? "restrict" : action;
        }
        continue;
      }
      if (this.#isKeyword("ENFORCED")) {
        this.#keyword("ENFORCED");
        continue;
      }
      // NOT ENFORCED, but not the NOT NULL a column definition may continue with.
      const next = this.tokens[this.#index + 1];
      if (
        this.#isKeyword("NOT") &&
        next?.kind === "identifier" &&
        next.quoted !== true &&
        next.text.toUpperCase() === "ENFORCED"
      ) {
        this.#keyword("NOT");
        this.#keyword("ENFORCED");
        enforced = false;
        continue;
      }
      break;
    }
    if (
      !enforced &&
      (nativeActions
        ? nativeActions.onDelete !== "restrict" && nativeActions.onDelete !== "no action"
        : onDelete !== "restrict")
    ) {
      throw new TypeError("A NOT ENFORCED foreign key cannot declare an ON DELETE action");
    }
    const key: ForeignKeyDefinition = {
      name,
      column: columns[0] ?? "",
      ...(columns.length === 1 ? {} : { columns }),
      parentTable,
      ...(parentColumns === undefined ? {} : { parentColumn: parentColumns[0], parentColumns }),
      onDelete,
      ...(enforced ? {} : { enforced: false }),
    };
    if (nativeActions) rememberForeignKeyActions(key, nativeActions);
    return key;
  }

  #referentialAction(): ReferentialSourceAction {
    if (this.#isKeyword("CASCADE")) {
      this.#keyword("CASCADE");
      return "cascade";
    }
    if (this.#isKeyword("SET")) {
      this.#keyword("SET");
      if (this.#isKeyword("DEFAULT")) {
        if (!recordDeclaredTypes)
          throw new TypeError("SET DEFAULT is not supported; use SET NULL or CASCADE");
        this.#keyword("DEFAULT");
        return "set default";
      }
      this.#keyword("NULL");
      return "set null";
    }
    if (this.#isKeyword("NO")) {
      this.#keyword("NO");
      this.#keyword("ACTION");
      return "no action";
    }
    this.#keyword("RESTRICT");
    return "restrict";
  }

  /**
   * `CHECK (expression)`: the text is kept as written so the catalog stores what the author
   * declared, and compiled once here to reject a constraint the engine could never evaluate.
   */
  #checkConstraint(fallbackName: string): { name: string; sql: string } {
    this.#keyword("CHECK");
    const open = this.#peek();
    this.#expectPunctuation("(");
    const expression = this.#expression();
    const close = this.#peek();
    this.#expectPunctuation(")");
    if (hasAggregate(expression) || containsWindow(expression)) {
      throw new TypeError(
        `${containsWindow(expression) ? "window" : "aggregate"} functions are not allowed in check constraints`,
      );
    }
    if (containsParameter(expression)) {
      throw new TypeError(`CHECK ${fallbackName} cannot take a parameter`);
    }
    return { name: fallbackName, sql: this.text.slice(open.start + 1, close.start).trim() };
  }

  /** Parses one whole expression and nothing else — the form a CHECK constraint stores. */
  parseExpression(): Expression {
    const expression = this.#expression();
    this.#take("eof");
    return expression;
  }

  /** Reads one column DEFAULT while preserving its authored SQL for catalog introspection. */
  #columnDefault(column: { readonly type: string; readonly sqlDomain?: SqlDomain }): ColumnDefault {
    const start = this.#peek().start;
    const expression = this.#expression();
    const sql = this.text.slice(start, this.#peek().start).trim();
    if (sql.length === 0) throw new TypeError("DEFAULT requires an expression");
    // 1.0 keeps a literal as one only where the column's type holds it as it is written: 7 for an
    // INTEGER, 'x' for a TEXT. Any other constant ('7' for an INTEGER, 5 for a TEXT, DATE
    // '2020-01-01', a BIGINT past 2^53) stays the SQL text it is, to be cast as PostgreSQL does.
    if (recordDeclaredTypes && expression.kind === "literal") {
      const { value } = expression;
      const fits =
        expression.internalSqlValue !== true &&
        (typeof value === "number"
          ? column.type === "number" || column.sqlDomain?.kind === "numeric"
          : typeof value === column.type);
      if (!fits) return { kind: "expression", sql };
    }
    return columnDefaultFor(
      expression,
      sql,
      recordDeclaredTypes && column.sqlDomain?.kind === "numeric",
    );
  }

  /** GENERATED [ALWAYS] AS (expression) STORED. */
  /**
   * Consumes `GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY` and answers true; leaves the
   * tokens alone and answers false for the stored generated-column form.
   */
  #identityClause():
    false | { readonly mode: "always" | "byDefault"; readonly optionsText?: string } {
    const start = this.#index;
    this.#keyword("GENERATED");
    let mode: "always" | "byDefault" | undefined;
    if (this.#isKeyword("BY")) {
      this.#keyword("BY");
      this.#keyword("DEFAULT");
      mode = "byDefault";
    } else if (this.#isKeyword("ALWAYS")) {
      this.#keyword("ALWAYS");
      mode = "always";
    }
    if (this.#isKeyword("AS")) {
      this.#keyword("AS");
      if (this.#isKeyword("IDENTITY")) {
        this.#keyword("IDENTITY");
        if (recordDeclaredTypes && mode === undefined)
          throw new TypeError("IDENTITY requires ALWAYS or BY DEFAULT");
        let optionsText: string | undefined;
        // Sequence options in parentheses: typed lowering parses START/INCREMENT; 0.x ignores them.
        if (this.#punctuation("(")) {
          const openStart = this.#peek().start;
          let depth = 1;
          while (depth > 0) {
            const token = this.#peek();
            if (token.kind === "eof") throw new TypeError("Unterminated identity options");
            this.#index += 1;
            if (token.kind === "punctuation" && token.text === "(") depth += 1;
            if (token.kind === "punctuation" && token.text === ")") depth -= 1;
          }
          if (recordDeclaredTypes) {
            const closeStart = this.tokens[this.#index - 1]?.start ?? openStart;
            optionsText = this.text.slice(openStart, closeStart).trim();
          }
        }
        return {
          mode: mode ?? "byDefault",
          ...(optionsText === undefined ? {} : { optionsText }),
        };
      }
    }
    this.#index = start;
    return false;
  }

  #generatedColumn(): ColumnGenerated {
    this.#keyword("GENERATED");
    if (this.#isKeyword("ALWAYS")) this.#keyword("ALWAYS");
    this.#keyword("AS");
    const open = this.#peek();
    this.#expectPunctuation("(");
    const expression = this.#expression();
    const close = this.#peek();
    this.#expectPunctuation(")");
    this.#keyword("STORED");
    if (containsParameter(expression))
      throw new TypeError("A generated column cannot take a parameter");
    if (hasAggregate(expression) || containsWindow(expression)) {
      throw new TypeError(
        `${containsWindow(expression) ? "window" : "aggregate"} functions are not allowed in column generation expressions`,
      );
    }
    return { kind: "stored", sql: this.text.slice(open.start + 1, close.start).trim() };
  }

  /** DROP VIEW [IF EXISTS] name (F031-16). */
  parseDropView(): CompiledStatement {
    this.#keyword("DROP");
    this.#keyword("VIEW");
    const ifExists = this.#ifClause("EXISTS");
    const view = this.#identifier();
    if (this.#isKeyword("RESTRICT")) this.#keyword("RESTRICT");
    this.#take("eof");
    return { kind: "drop-view", view, ...(ifExists ? { ifExists: true } : {}) };
  }

  /** DROP INDEX [IF EXISTS] name. */
  parseDropIndex(): CompiledStatement {
    this.#keyword("DROP");
    this.#keyword("INDEX");
    const ifExists = this.#ifClause("EXISTS");
    const index = this.#identifier();
    this.#take("eof");
    return { kind: "drop-index", index, ...(ifExists ? { ifExists: true } : {}) };
  }

  /** DROP TABLE [IF EXISTS] name (F031-13). */
  parseDropTable(): CompiledStatement {
    this.#keyword("DROP");
    this.#keyword("TABLE");
    const ifExists = this.#ifClause("EXISTS");
    const table = this.#identifier();
    // RESTRICT is the standard's default and the only behaviour here: nothing cascades, because
    // the engine has no dependent objects a drop could reach.
    if (this.#isKeyword("RESTRICT")) this.#keyword("RESTRICT");
    else if (this.#isKeyword("CASCADE")) {
      throw new TypeError("DROP TABLE CASCADE is not supported; drop dependents explicitly");
    }
    this.#take("eof");
    return { kind: "drop-table", table, ...(ifExists ? { ifExists: true } : {}) };
  }

  /** ALTER TABLE name ADD/DROP [COLUMN] (F031), or RENAME [COLUMN] a TO b. */
  parseAlterTable(): CompiledStatement {
    this.#keyword("ALTER");
    this.#keyword("TABLE");
    const tableToken = this.#peek();
    const tableQuoted = tableToken.quoted === true;
    const table = this.#identifier();
    if (this.#isKeyword("RENAME")) {
      this.#keyword("RENAME");
      if (this.#isKeyword("TO")) {
        throw new TypeError(
          "ALTER TABLE RENAME TO is not supported; create the new table and copy the rows with INSERT … SELECT",
        );
      }
      if (this.#isKeyword("CONSTRAINT")) {
        throw new TypeError("ALTER TABLE RENAME CONSTRAINT is not supported");
      }
      if (this.#isKeyword("COLUMN")) this.#keyword("COLUMN");
      const from = this.#identifier();
      this.#keyword("TO");
      const to = this.#identifier();
      this.#take("eof");
      return { kind: "rename-column", table, from, to };
    }
    if (this.#isKeyword("DROP")) {
      this.#keyword("DROP");
      if (this.#isKeyword("COLUMN")) this.#keyword("COLUMN");
      const ifExists = this.#ifClause("EXISTS");
      const column = this.#identifier();
      if (this.#isKeyword("RESTRICT")) this.#keyword("RESTRICT");
      else if (this.#isKeyword("CASCADE")) {
        throw new TypeError(
          "ALTER TABLE DROP COLUMN CASCADE is not supported; drop dependents explicitly",
        );
      }
      this.#take("eof");
      return {
        kind: "drop-column",
        table,
        column,
        ...(ifExists ? { ifExists: true } : {}),
      };
    }
    this.#keyword("ADD");
    if (this.#isKeyword("COLUMN")) this.#keyword("COLUMN");
    const ifNotExists = this.#ifClause("NOT", "EXISTS");
    const colToken = this.#peek();
    const colQuoted = colToken.quoted === true;
    const name = this.#identifier();
    const parsedType = this.#columnType();
    const serial = recordDeclaredTypes && parsedType.serial === true;
    const columnType = recordDeclaredTypes
      ? (({ serial: _serial, ...rest }) => {
          void _serial;
          return rest;
        })(parsedType)
      : parsedType;
    let nullable = !serial;
    let defaultValue: ColumnDefault | undefined = serial ? { kind: "autoincrement" } : undefined;
    let generatedValue: ColumnGenerated | undefined;
    let identityDeclared = false;
    let explicitNull = false;
    for (;;) {
      if (this.#isKeyword("DEFAULT")) {
        if (recordDeclaredTypes && (identityDeclared || serial))
          throw new TypeError(`Conflicting identity declarations for column ${name}`);
        this.#keyword("DEFAULT");
        defaultValue = this.#columnDefault(columnType);
        continue;
      }
      if (recordDeclaredTypes && this.#isKeyword("GENERATED")) {
        const identity = this.#identityClause();
        if (identity) {
          if (defaultValue !== undefined || generatedValue !== undefined || explicitNull)
            throw new TypeError(`Conflicting identity declarations for column ${name}`);
          identityDeclared = true;
          defaultValue = { kind: "autoincrement" };
          if (identity.mode === "always") rememberAlwaysIdentity(defaultValue);
          if (identity.optionsText !== undefined)
            rememberIdentityOptionsText(defaultValue, identity.optionsText);
          nullable = false;
          continue;
        }
        if (identityDeclared)
          throw new TypeError(`Conflicting identity declarations for column ${name}`);
        generatedValue = this.#generatedColumn();
        continue;
      }
      if (this.#isKeyword("NOT")) {
        this.#keyword("NOT");
        this.#keyword("NULL");
        nullable = false;
        continue;
      }
      if (this.#isKeyword("NULL")) {
        this.#keyword("NULL");
        if (recordDeclaredTypes && (identityDeclared || serial))
          throw new TypeError(`Conflicting identity declarations for column ${name}`);
        explicitNull = true;
        nullable = true;
        continue;
      }
      break;
    }
    this.#take("eof");
    // PostgreSQL fills existing rows with a constant DEFAULT when the column is added, which is
    // also what lets the column be NOT NULL. An expression default (NOW(), nextval) is evaluated
    // per write, so it fills only the rows written afterwards.
    const backfill = defaultValue?.kind === "literal" ? defaultValue.value : undefined;
    const addedColumn = {
      name,
      ...columnType,
      ...(nullable ? { nullable: true } : {}),
      ...(defaultValue === undefined ? {} : { defaultValue }),
      ...(generatedValue === undefined ? {} : { generatedValue }),
      ...(backfill === undefined ? {} : { backfill }),
    };
    if (unboundedVarcharNodes.has(parsedType)) unboundedVarcharNodes.add(addedColumn);
    const added: CompiledStatement = {
      kind: "add-column",
      table,
      column: addedColumn,
      ...(backfill === undefined ? {} : { allowNonNullableWithBackfill: true }),
      ...(ifNotExists ? { ifNotExists: true } : {}),
    };
    if (recordDeclaredTypes)
      rememberIdentifierSource(added, [table, name], [tableQuoted, colQuoted]);
    return added;
  }

  /** A type name's precision, scale, or width: plain digits, as PostgreSQL requires there. */
  #typeWidth(): number {
    const token = this.#take("number");
    if (!/^\d+$/.test(token.text)) {
      throw new SqlCompileError(
        `A type width must be an integer: ${token.text}`,
        token.start,
        token.end - token.start,
      );
    }
    return Number(token.text);
  }

  #numericType(): Extract<SqlDomain, { kind: "numeric" }> {
    const domain: Extract<SqlDomain, { kind: "numeric" }> = { kind: "numeric" };
    const start = this.#peek().start;
    if (!this.#punctuation("(")) return domain;
    if (!recordDeclaredTypes) {
      const precision = this.#typeWidth();
      const scale = this.#punctuation(",") ? this.#typeWidth() : 0;
      this.#expectPunctuation(")");
      return { ...domain, precision, scale };
    }

    // Parse the whole modifier list before resolving it: IF NOT EXISTS skips type resolution,
    // but never skips SQL syntax. The separate parser keeps placeholders and function flags
    // inside the modifier list out of the surrounding statement.
    const syntax = this.parsingTypeModifiers
      ? this
      : new Parser(this.tokens, this.text, true, this.legacy);
    syntax.#index = this.#index;
    const modifiers: Array<string | null> = [];
    let end: number;
    try {
      do {
        const first = syntax.#index;
        syntax.#expression();
        modifiers.push(numericModifierText(this.tokens, first, syntax.#index));
      } while (syntax.#punctuation(","));
      end = syntax.#peek().end;
      syntax.#expectPunctuation(")");
    } catch (error) {
      if (!(error instanceof TypeError) || error instanceof SqlCompileError) throw error;
      const token = syntax.#peek();
      const spelling =
        this.text.slice(token.start, token.end) || (token.numericSource ?? token.text);
      throw new SqlCompileError(
        token.kind === "eof"
          ? "syntax error at end of input"
          : `syntax error at or near "${spelling}"`,
        token.start,
        token.end - token.start,
      );
    }
    this.#index = syntax.#index;
    if (this.parsingTypeModifiers) return domain;

    // PostgreSQL extracts simple constants from the full list before int4 conversion, and
    // converts every modifier before checking NUMERIC's arity and ranges.
    const fail = (state: SqlTypeModifierError["sqlState"], message: string) => {
      rememberTypeModifierError(
        domain,
        new SqlTypeModifierError(message, start, end - start, state),
      );
      return domain;
    };
    if (!modifiers.every((text) => text !== null))
      return fail("42601", "type modifiers must be simple constants or identifiers");
    const values: number[] = [];
    for (const text of modifiers) {
      const value = integerInput(text, 32);
      if (value === "22003") return fail(value, `value "${text}" is out of range for type integer`);
      if (value === "22P02") return fail(value, `invalid input syntax for type integer: "${text}"`);
      values.push(Number(value));
    }
    if (values.length > 2) return fail("22023", "invalid NUMERIC type modifier");
    const [precision = 0, scale = 0] = values;
    const error = numericTypmodError(precision, scale);
    return error === null ? { ...domain, precision, scale } : fail("22023", error);
  }

  /**
   * `operand` cast to the type name that follows: a CAST call, whose target travels as a literal
   * second argument. next/ also takes PostgreSQL's array types, `T[]` and `T[3]` in any number of
   * dimensions (it ignores both the size and the number), with the element type as the target.
   */
  #castTo(operand: Expression): Expression {
    const target = this.#castTargetLiteral();
    let array = false;
    while (recordDeclaredTypes && this.#peek().text === "[") {
      const sized = this.tokens[this.#index + 1]?.kind === "number" ? 1 : 0;
      if (this.tokens[this.#index + 1 + sized]?.text !== "]") break;
      this.#index += 2 + sized;
      array = true;
    }
    return {
      kind: "call",
      name: array ? "MINNOW_ARRAY_CAST" : "CAST",
      arguments: [operand, target],
    };
  }

  /**
   * A CAST target as the literal second argument of the CAST call. TIMESTAMP, TIMESTAMP WITHOUT
   * TIME ZONE, and DATETIME carry the `timestamp` mark: the value is the same instant as a
   * TIMESTAMPTZ cast's, but PostgreSQL renders it as text without the zone.
   */
  #castTargetLiteral(): Extract<Expression, { kind: "literal" }> {
    const start = this.#index;
    const { value, ...declared } = this.#castTarget();
    if (declared.declaredTypeName !== undefined || declared.declaredLength !== undefined)
      return { kind: "literal", value, ...declared };
    if (value === "string") {
      const lit: Extract<Expression, { kind: "literal" }> = { kind: "literal", value };
      if (recordDeclaredTypes) {
        const head = this.tokens[start]?.text.toUpperCase();
        const second = this.tokens[start + 1]?.text.toUpperCase();
        if (head === "VARCHAR" || (head === "CHARACTER" && second === "VARYING")) {
          unboundedVarcharNodes.add(lit);
        }
      }
      return lit;
    }
    if (value !== "datetime") return { kind: "literal", value };
    const words = this.tokens
      .slice(start, this.#index)
      .map((token) => token.text.toUpperCase())
      .join(" ");
    const local = !words.startsWith("TIMESTAMPTZ") && !words.endsWith(" WITH TIME ZONE");
    return local ? { kind: "literal", value, timestamp: true } : { kind: "literal", value };
  }

  /**
   * A CAST target: the SqlColumnType, or "number-integer" for the truncating integer names, and a
   * numeric target's declared name under `compileWithDeclaredTypes`.
   */
  #castTarget(): {
    value: string;
    declaredTypeName?: DeclaredNumericTypeName;
    declaredLength?: DeclaredTextLength;
  } {
    const typeToken = this.#peek();
    const declared = this.#identifier();
    const word = declared.toUpperCase();
    if (recordDeclaredTypes && typeToken.quoted === true && !builtInCatalogType(declared))
      return { value: `enum:${declared}` };
    if (word === "NUMERIC" || word === "DECIMAL") {
      const domain = this.#numericType();
      const { precision, scale } = domain;
      const error = typeModifierError(domain);
      // AST normalization copies the target's value. Defer reporting until the target is resolved.
      if (error !== undefined) {
        this.#hasInvalidNumericTarget = true;
        return { value: `numeric:!${error.sqlState}:${error.message}` };
      }
      return {
        value: `numeric:${String(precision ?? "")}:${String(scale ?? "")}`,
      };
    }
    if (["JSON", "JSONB", "UUID", "DATE", "TIME", "INTERVAL"].includes(word)) {
      // `TIME WITH TIME ZONE` is the TIME domain: the zone tail is read with the type name.
      this.#multiWordTypeTail(word);
      return { value: word.toLowerCase() };
    }
    if (word === "DOUBLE" && (!recordDeclaredTypes || this.#isKeyword("PRECISION"))) {
      this.#keyword("PRECISION");
      return { value: "number", ...declaredType(word) };
    }
    const mapped = createTableTypeNames.get(word);
    if (mapped === undefined) {
      // Only the rebuild resolves user-defined names against its immutable catalog.
      if (recordDeclaredTypes)
        return { value: `enum:${typeToken.quoted === true ? declared : declared.toLowerCase()}` };
      throw new TypeError(`Unsupported CAST target: ${word}`);
    }
    const multiWord = this.#multiWordTypeTail(word);
    let width: number | undefined;
    if (this.#punctuation("(")) {
      width = this.#typeWidth();
      if (this.#punctuation(",")) this.#typeWidth();
      this.#expectPunctuation(")");
      // PostgreSQL writes a timestamp's precision before its zone: `TIMESTAMP(3) WITH TIME ZONE`.
      if (!multiWord && word === "TIMESTAMP") this.#multiWordTypeTail(word);
    }
    return {
      value: integerTypeNames.has(word) ? "number-integer" : mapped,
      ...declaredType(word, width, multiWord),
    };
  }

  /**
   * `TIMESTAMP`'s `WITH TIME ZONE` or `WITHOUT TIME ZONE` tail: which one was written, consumed,
   * or undefined when the next words are not one.
   */
  #timestampZoneTail(word: string): "with" | "without" | undefined {
    if (word !== "TIMESTAMP" || !(this.#isKeyword("WITH") || this.#isKeyword("WITHOUT"))) {
      return undefined;
    }
    const zone = this.#isKeyword("WITH") ? "with" : "without";
    this.#keyword(zone === "with" ? "WITH" : "WITHOUT");
    this.#keyword("TIME");
    this.#keyword("ZONE");
    return zone;
  }

  /**
   * The words PostgreSQL's multi-word type names carry after their first word: `CHARACTER
   * VARYING`, `TIMESTAMP WITH TIME ZONE`, `TIMESTAMP WITHOUT TIME ZONE`, `TIME WITH TIME ZONE`.
   * Each maps onto the same storage as its one-word spelling, so the tail is consumed; a CAST
   * reads a timestamp's zone from the words it spans. Returns whether a tail was present.
   */
  #multiWordTypeTail(word: string): boolean {
    if (word === "CHARACTER" && this.#isKeyword("VARYING")) {
      this.#keyword("VARYING");
      return true;
    }
    if (
      (word === "TIMESTAMP" || word === "TIME") &&
      (this.#isKeyword("WITH") || this.#isKeyword("WITHOUT"))
    ) {
      this.#keyword(this.#isKeyword("WITH") ? "WITH" : "WITHOUT");
      this.#keyword("TIME");
      this.#keyword("ZONE");
      return true;
    }
    return false;
  }

  #columnType(): {
    type: SqlColumnType;
    integer?: true;
    sqlDomain?: SqlDomain;
    withoutTimeZone?: true;
    serial?: true;
    declaredTypeName?: DeclaredNumericTypeName;
    declaredLength?: DeclaredTextLength;
  } {
    const typeToken = this.#peek();
    const declared = this.#identifier();
    const word = declared.toUpperCase();
    if (recordDeclaredTypes && typeToken.quoted === true && !builtInCatalogType(declared))
      return { type: "string", sqlDomain: { kind: "enum", name: declared, values: [] } };
    if (word === "SERIAL" || word === "BIGSERIAL" || word === "SMALLSERIAL") {
      // PostgreSQL's serial pseudo-types: an integer column fed by an auto-increment default.
      return {
        type: "number",
        integer: true,
        serial: true,
        ...declaredType(word),
      };
    }
    if (word === "NUMERIC" || word === "DECIMAL") {
      const numericDomain = this.#numericType();
      if (this.#punctuation("[")) {
        this.#expectPunctuation("]");
        const modifierError = typeModifierError(numericDomain);
        if (modifierError !== undefined) {
          const arrayDomain: SqlDomain = { kind: "array", element: word };
          rememberTypeModifierError(arrayDomain, modifierError);
          return { type: "string", sqlDomain: arrayDomain };
        }
        if (numericDomain.precision !== undefined || numericDomain.scale !== undefined) {
          throw new TypeError(`Parameterized ${word} array types are not supported`);
        }
        return { type: "string", sqlDomain: { kind: "array", element: word } };
      }
      return {
        type: "string",
        sqlDomain: numericDomain,
      };
    }
    if (["JSON", "JSONB", "UUID", "DATE", "TIME", "INTERVAL"].includes(word)) {
      // `TIME WITH TIME ZONE` stays the TIME domain: the zone tail is read with the type name.
      this.#multiWordTypeTail(word);
      if (this.#punctuation("[")) {
        this.#expectPunctuation("]");
        if (word === "JSON" || word === "JSONB") {
          throw new TypeError(`${word}[] array types are not supported`);
        }
        return { type: "string", sqlDomain: { kind: "array", element: word } };
      }
      return { type: "string", sqlDomain: { kind: word.toLowerCase() as "json" } };
    }
    if (word === "DOUBLE") {
      this.#keyword("PRECISION");
      if (this.#punctuation("[")) {
        this.#expectPunctuation("]");
        return { type: "string", sqlDomain: { kind: "array", element: "DOUBLE PRECISION" } };
      }
      return { type: "number", ...declaredType(word) };
    }
    const mapped = createTableTypeNames.get(word);
    if (mapped === undefined) {
      return {
        type: "string",
        sqlDomain: {
          kind: "enum",
          name:
            recordDeclaredTypes && typeToken.quoted !== true ? declared.toLowerCase() : declared,
          values: [],
        },
      };
    }
    // `TIME WITH TIME ZONE` stays the TIME domain: the zone tail is parsed with the type name.
    let zone = this.#timestampZoneTail(word);
    let multiWord = zone !== undefined || this.#multiWordTypeTail(word);
    // Character widths document intent and do not truncate values; neither does a timestamp's
    // precision, since every datetime keeps its milliseconds. `FLOAT(p)` keeps p for its
    // declared name only.
    let width: number | undefined;
    if (this.#punctuation("(")) {
      width = this.#typeWidth();
      if (this.#punctuation(",")) {
        throw new TypeError(`${word} takes one width`);
      }
      this.#expectPunctuation(")");
      // PostgreSQL writes a timestamp's precision before its zone: `TIMESTAMP(3) WITH TIME ZONE`.
      if (!multiWord) {
        zone = this.#timestampZoneTail(word);
        multiWord = zone !== undefined;
      }
    }
    if (mapped === "datetime") declaredType(word, width, multiWord);
    const isVaryingChar = word === "VARCHAR" || (word === "CHARACTER" && multiWord);
    const isFixedChar = word === "CHAR" || (word === "CHARACTER" && !multiWord);
    if ((isVaryingChar || isFixedChar) && width !== undefined) {
      const limit =
        width < 1
          ? "must be at least 1"
          : width > MAX_CHARACTER_LENGTH
            ? `cannot exceed ${String(MAX_CHARACTER_LENGTH)}`
            : undefined;
      if (limit !== undefined)
        throw new SqlTypeModifierError(
          `length for type ${isVaryingChar ? "varchar" : "char"} ${limit}`,
          typeToken.start,
          0,
          "22023",
        );
    }
    if (word === "FLOAT" && width !== undefined && (width < 1 || width > 53))
      throw new SqlTypeModifierError(
        `precision for type float must be ${width < 1 ? "at least 1 bit" : "less than 54 bits"}`,
        typeToken.start,
        0,
        "22023",
      );
    if (this.#punctuation("[")) {
      this.#expectPunctuation("]");
      if (isVaryingChar || isFixedChar) {
        if (isFixedChar) {
          throw new TypeError(`Fixed-length ${word}[] array types are not supported`);
        }
        if (width !== undefined) {
          throw new TypeError(
            `Parameterized ${multiWord ? "CHARACTER VARYING" : word}(n)[] array types are not supported`,
          );
        }
      }
      const element =
        mapped === "datetime"
          ? word === "TIMESTAMPTZ" || zone === "with"
            ? "TIMESTAMPTZ"
            : "TIMESTAMP"
          : isVaryingChar
            ? "VARCHAR"
            : word === "FLOAT" && width !== undefined && width <= 24
              ? "REAL"
              : word;
      return { type: "string", sqlDomain: { kind: "array", element } };
    }
    if (mapped === "datetime") {
      // TIMESTAMP and TIMESTAMP WITHOUT TIME ZONE are PostgreSQL's `timestamp`, whose text has no
      // zone; DATETIME reads the same way, as it does in a CAST. TIMESTAMPTZ and TIMESTAMP WITH
      // TIME ZONE are instants. Both kinds store the same UTC instant.
      const zoned = word === "TIMESTAMPTZ" || zone === "with";
      return zoned ? { type: mapped } : { type: mapped, withoutTimeZone: true };
    }
    const result = {
      type: mapped,
      ...(integerTypeNames.has(word) ? { integer: true as const } : {}),
      ...declaredType(word, width, multiWord),
    };
    if (
      recordDeclaredTypes &&
      mapped === "string" &&
      width === undefined &&
      (word === "VARCHAR" || (word === "CHARACTER" && multiWord))
    ) {
      unboundedVarcharNodes.add(result);
    }
    return result;
  }

  parseMutation(
    keyword: "INSERT" | "UPDATE" | "DELETE",
    declarations: readonly CompiledQuery[] = [],
  ): CompiledStatement {
    const statement =
      keyword === "INSERT"
        ? this.#insertStatement()
        : keyword === "UPDATE"
          ? this.#updateStatement()
          : this.#deleteStatement();
    this.#take("eof");
    if (recordDeclaredTypes && declarations.length > 0) {
      retainCatalogDeclarations(statement);
      const scopes = (this.#declarationScopes ??= new Map());
      const inner = scopes.get(statement);
      scopes.set(statement, inner === undefined ? declarations : [...declarations, ...inner]);
    }
    this.#publishDeclarations(statement);
    this.legacy?.resolveStatementExactNumericConstants(statement);
    return statement;
  }

  #insertStatement(): CompiledStatement {
    this.#keyword("INSERT");
    this.#keyword("INTO");
    const table = this.#identifier();
    // PostgreSQL's `INSERT INTO t AS alias`: the name ON CONFLICT and RETURNING may qualify the
    // target row by. Unlike UPDATE and DELETE, the AS is required, as it is in PostgreSQL.
    let alias: string | undefined;
    if (this.#isKeyword("AS")) {
      this.#keyword("AS");
      alias = this.#entryName(this.#identifier());
    }
    const aliased = alias === undefined ? {} : { alias };
    const columns: string[] = [];
    if (!this.#parenthesizedQueryAhead() && this.#punctuation("(")) {
      for (;;) {
        columns.push(this.#identifier());
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
    }
    if (new Set(columns).size !== columns.length) {
      throw new TypeError("INSERT columns must be unique");
    }
    if (this.#isKeyword("DEFAULT")) {
      this.#keyword("DEFAULT");
      this.#keyword("VALUES");
      return {
        kind: "insert",
        table,
        columns,
        rows: [[]],
        defaultValues: true,
        ...aliased,
        ...this.#onConflictClause(table, alias),
        ...this.#returningClause(table, alias),
      };
    }
    const wrapped = this.#parenthesizedValuesAhead();
    const values = this.#index;
    const listed = wrapped === 0 && this.#isKeyword("VALUES") ? this.#insertRows(columns) : [];
    // `VALUES (…) UNION SELECT …`: the rows are the first member of a query.
    const member =
      recordDeclaredTypes && listed.length > 0 && afterQueryMember.has(this.#wordAt(this.#index));
    if (member) this.#index = values;
    if (
      member ||
      this.#isKeyword("SELECT") ||
      this.#isKeyword("WITH") ||
      (listed.length === 0 && wrapped === 0 && this.#peek().text === "(") ||
      (recordDeclaredTypes && this.#atTable(this.#index))
    ) {
      // Any query expression feeds INSERT: a plain SELECT, a WITH, a set operation, or a
      // parenthesized member; ON CONFLICT then applies to the produced rows as it does to VALUES.
      const insertSource = this.#queryExpression("(insert select)");
      if (this.#hasInvalidNumericTarget) requireTypeAnalysis(insertSource);
      if (this.legacy !== undefined) {
        this.legacy.annotatePlanTimestampText(insertSource);
        this.legacy.annotatePlanIntegerDivision(insertSource);
        this.legacy.resolvePlanExactNumericConstants(insertSource);
      }
      const query = planHasPendingSelectShapes(insertSource)
        ? insertSource
        : this.legacy !== undefined
          ? this.legacy.optimizePlan(insertSource)
          : optimizeNativePlan(insertSource, { nested: true });
      if (recordDeclaredTypes) copyCatalogDeclarations(insertSource, query);
      // A set operation or VALUES source projects `*` over its members until execution; the
      // materialized result is checked against the column list then, like every other source.
      if (
        !planHasPendingSelectShapes(query) &&
        !query.select.some((item) => item.expression.kind === "wildcard") &&
        columns.length > 0 &&
        query.select.length !== columns.length
      ) {
        throw new TypeError("INSERT ... SELECT must produce exactly the insert column count");
      }
      return {
        kind: "insert",
        table,
        columns,
        rows: [],
        query,
        ...aliased,
        ...this.#onConflictClause(table, alias),
        ...this.#returningClause(table, alias),
      };
    }
    for (let k = 0; k < wrapped; k += 1) this.#expectPunctuation("(");
    const rows = listed.length > 0 ? listed : this.#insertRows(columns);
    for (let k = 0; k < wrapped; k += 1) this.#expectPunctuation(")");
    return {
      kind: "insert",
      table,
      columns,
      rows,
      ...aliased,
      ...this.#onConflictClause(table, alias),
      ...this.#returningClause(table, alias),
    };
  }

  /** The rows of `INSERT … VALUES`, each as wide as the column list. */
  #insertRows(columns: readonly string[]): InsertValue[][] {
    this.#keyword("VALUES");
    const rows: InsertValue[][] = [];
    for (;;) {
      this.#expectPunctuation("(");
      const values: InsertValue[] = [];
      for (;;) {
        values.push(this.#insertValue("INSERT values"));
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
      if (columns.length > 0 && values.length !== columns.length) {
        throw new TypeError("Each INSERT row must match the column list length");
      }
      rows.push(values);
      if (!this.#punctuation(",")) break;
    }
    return rows;
  }

  /**
   * The parentheses around an INSERT's `(VALUES …)` when nothing but ON CONFLICT or RETURNING
   * follows them: the same as no parentheses. Else 0: `(VALUES …) UNION …` is a query.
   */
  #parenthesizedValuesAhead(): number {
    const at = (index: number): string | undefined => {
      const token = this.tokens[index];
      if (token?.kind === "punctuation") return token.text;
      if (token?.kind === "identifier" && token.quoted !== true) return token.text.toUpperCase();
      return token?.kind === "eof" ? "" : undefined;
    };
    let wrapped = 0;
    while (at(this.#index + wrapped) === "(") wrapped += 1;
    let index = this.#index + wrapped;
    if (wrapped === 0 || at(index) !== "VALUES") return 0;
    do {
      const close = at(index + 1) === "(" ? this.#closing(index + 1) : undefined;
      if (close === undefined) return 0;
      index = close + 1;
    } while (at(index) === ",");
    for (let k = 0; k < wrapped; k += 1) if (at(index + k) !== ")") return 0;
    const next = at(index + wrapped);
    return next === "" || next === "ON" || next === "RETURNING" ? wrapped : 0;
  }

  #onConflictClause(
    table: string,
    alias?: string,
  ): {
    onConflict?: {
      column: string;
      columns?: string[];
      anyTarget?: true;
      action: "nothing" | "replace" | "update";
      assignments?: Array<{ column: string; expression: Expression }>;
      where?: Expression;
    };
  } {
    if (!this.#isKeyword("ON")) return {};
    this.#keyword("ON");
    this.#keyword("CONFLICT");
    if (this.#isKeyword("ON")) {
      throw new TypeError(
        "ON CONFLICT ON CONSTRAINT is not supported; name the constraint's columns: ON CONFLICT (column, …)",
      );
    }
    if (this.#isKeyword("DO")) {
      // PostgreSQL lets DO NOTHING omit the conflict target (any unique key); DO UPDATE has to
      // name one. Kysely's `onConflict((oc) => oc.doNothing())` emits exactly this spelling.
      this.#keyword("DO");
      this.#keyword("NOTHING");
      return { onConflict: { column: "", anyTarget: true, action: "nothing" } };
    }
    this.#expectPunctuation("(");
    const columns: string[] = [];
    for (;;) {
      columns.push(this.#identifier());
      if (!this.#punctuation(",")) break;
    }
    this.#expectPunctuation(")");
    const column = columns[0];
    if (column === undefined) throw new TypeError("ON CONFLICT needs at least one column");
    const target = columns.length === 1 ? {} : { columns };
    this.#keyword("DO");
    if (this.#isKeyword("NOTHING")) {
      this.#keyword("NOTHING");
      return { onConflict: { column, ...target, action: "nothing" } };
    }
    // Minnow's concise whole-row upsert spelling. Unlike DO UPDATE SET, it also has an exact
    // meaning for a table whose unique key is its only column.
    if (this.#isKeyword("REPLACE")) {
      this.#keyword("REPLACE");
      return { onConflict: { column, ...target, action: "replace" } };
    }
    this.#keyword("UPDATE");
    this.#keyword("SET");
    const assigned = new Set<string>();
    const assignments: Array<{ column: string; expression: Expression }> = [];
    for (;;) {
      const target = this.#identifier();
      this.#operator("=");
      if (assigned.has(target)) {
        throw new TypeError(`ON CONFLICT DO UPDATE sets a column twice: ${target}`);
      }
      if (columns.includes(target)) {
        throw new TypeError("ON CONFLICT DO UPDATE cannot reassign the conflict key");
      }
      assigned.add(target);
      assignments.push({
        column: target,
        expression: rewriteUpsertExpression(
          recordDeclaredTypes ? this.#updateAssignmentValue() : this.#expression(),
          table,
          alias,
        ),
      });
      if (!this.#punctuation(",")) break;
    }
    let where: Expression | undefined;
    if (this.#isKeyword("WHERE")) {
      this.#keyword("WHERE");
      where = rewriteUpsertExpression(this.#expression(), table, alias);
    }
    return {
      onConflict: {
        column,
        ...target,
        action: "update",
        assignments,
        ...(where === undefined ? {} : { where }),
      },
    };
  }

  /** RETURNING *, target.*, or [target.]col, ... — execution owns the row semantics. */
  /**
   * RETURNING: `*`, `target.*`, or a list of items. A list of plain (optionally target-qualified)
   * columns keeps the column form; any other item — an expression, a function call, an
   * aliased column — is carried as an expression list that the executor evaluates over the
   * affected rows through an ordinary SELECT, with the statement text of each item.
   */
  #returningClause(
    table: string,
    alias?: string,
    from?: MutationSources,
  ): { returning?: string[] | "*"; returningSources?: true; returningItems?: ReturningItem[] } {
    if (!this.#isKeyword("RETURNING")) return {};
    this.#keyword("RETURNING");
    if (this.#symbolAhead("*")) {
      this.#index += 1;
      return recordDeclaredTypes && from !== undefined
        ? { returning: "*", returningSources: true }
        : { returning: "*" };
    }
    const items: ReturningItem[] = [];
    let plain = true;
    for (;;) {
      const start = this.#peek();
      if (start.kind === "identifier" && this.#symbolAhead(".", 1) && this.#symbolAhead("*", 2)) {
        this.#index += 3;
        if (start.text !== table && this.#entryName(start.text) !== alias) {
          throw new TypeError(`RETURNING qualifier must name the target table: ${alias ?? table}`);
        }
        if (items.length > 0 || this.#symbolAhead(",")) {
          throw new TypeError("RETURNING target.* must be the only returned item");
        }
        return { returning: "*" };
      }
      const expression = this.#expression();
      const end = this.tokens[this.#index - 1] ?? start;
      let outputAlias = defaultAlias(expression);
      let explicit = false;
      if (this.#isKeyword("AS")) {
        this.#keyword("AS");
        outputAlias = this.#identifier();
        explicit = true;
      } else if (this.#bareLabelAhead()) {
        outputAlias = this.#identifier();
        explicit = true;
      }
      let column: string | undefined;
      if (expression.kind === "column") {
        const parts = identifierSource(expression)?.parts ?? expression.reference.split(".");
        if (parts.length === 1) column = parts[0];
        else if (parts.length === 2 && (parts[0] === this.#entryName(table) || parts[0] === alias))
          column = parts[1];
        else {
          // PostgreSQL's RETURNING may also qualify a column of an UPDATE … FROM or DELETE … USING
          // source; here `*` and a name alone reach it, so say which qualifier was refused.
          throw new TypeError(
            `RETURNING qualifier must name the target table: ${alias ?? table} ` +
              `(a column of ${parts.slice(0, -1).join(".")} is returned by its name alone, or by *)`,
          );
        }
      }
      if (column === undefined || explicit) plain = false;
      items.push({
        sql: this.text.slice(start.start, end.end),
        alias: outputAlias,
        expression,
        ...(column === undefined ? {} : { column }),
      });
      if (!this.#punctuation(",")) break;
    }
    if (plain) return { returning: items.map((item) => item.column ?? item.alias) };
    for (const item of items) {
      if (hasAggregate(item.expression)) {
        throw new TypeError("RETURNING cannot use aggregate functions");
      }
    }
    const aliases = new Set<string>();
    for (const item of items) {
      if (aliases.has(item.alias)) {
        if (!recordDeclaredTypes) throw new TypeError(`Duplicate output column: ${item.alias}`);
        // The number is not part of the name a result shows (minted-names.ts).
        let suffix = 2;
        while (aliases.has(numbered(item.alias, suffix))) suffix += 1;
        item.alias = numbered(item.alias, suffix);
      }
      aliases.add(item.alias);
    }
    return { returningItems: items };
  }

  /**
   * MERGE INTO target USING source ON condition WHEN [NOT] MATCHED [AND …] THEN … (F312).
   * The source may be a table, a view, or a query; each WHEN clause carries its own optional
   * condition, and the branches are kept in the order written, which is the order they are tried.
   */
  parseMerge(): CompiledStatement {
    this.#keyword("MERGE");
    this.#keyword("INTO");
    const table = this.#identifier();
    const alias = this.#entryName(this.#sourceAlias() ?? table);
    this.#keyword("USING");
    let source: Extract<CompiledStatement, { kind: "merge" }>["source"];
    if (this.#symbolAhead("(")) {
      const open = this.#peek();
      this.#expectPunctuation("(");
      const before = this.parameterCount;
      this.#queryExpression("(merge source)");
      if (this.parameterCount !== before) {
        throw new TypeError(
          "A MERGE source query cannot take parameters; bind them in the branches",
        );
      }
      const close = this.#peek();
      this.#expectPunctuation(")");
      const sourceAlias = this.#derivedAlias("A MERGE source query");
      source = {
        alias: this.#entryName(sourceAlias),
        sql: this.text.slice(open.start + 1, close.start).trim(),
      };
    } else {
      const name = this.#identifier();
      source = { alias: this.#entryName(this.#sourceAlias() ?? name), table: name };
    }
    if (this.#punctuation("(")) source.columnAliases = this.#columnAliases();
    if (source.alias === alias) throw new TypeError("MERGE source and target need distinct names");
    this.#keyword("ON");
    const on = this.#expression();
    const branches: MergeBranch[] = [];
    while (this.#isKeyword("WHEN")) {
      this.#keyword("WHEN");
      let matched = true;
      if (this.#isKeyword("NOT")) {
        this.#keyword("NOT");
        matched = false;
      }
      this.#keyword("MATCHED");
      if (this.#isKeyword("BY")) {
        // WHEN NOT MATCHED BY SOURCE/TARGET walks the target rather than the source, which this
        // implementation does not do.
        throw new TypeError("MERGE ... MATCHED BY SOURCE and BY TARGET are not supported");
      }
      let condition: Expression | undefined;
      if (this.#isKeyword("AND")) {
        this.#keyword("AND");
        condition = this.#expression();
      }
      this.#keyword("THEN");
      if (recordDeclaredTypes && this.#isKeyword("DO")) {
        this.#keyword("DO");
        this.#keyword("NOTHING");
        if (matched) {
          const action = { kind: "delete" as const };
          rememberMergeNothingAction(action);
          branches.push({
            when: "matched",
            ...(condition === undefined ? {} : { condition }),
            action,
          });
        } else {
          const action = {
            kind: "insert" as const,
            columns: [] as string[],
            values: [] as Expression[],
          };
          rememberMergeNothingAction(action);
          branches.push({
            when: "not-matched",
            ...(condition === undefined ? {} : { condition }),
            action,
          });
        }
        continue;
      }
      if (matched) {
        if (this.#isKeyword("DELETE")) {
          this.#keyword("DELETE");
          branches.push({
            when: "matched",
            ...(condition === undefined ? {} : { condition }),
            action: { kind: "delete" },
          });
          continue;
        }
        this.#keyword("UPDATE");
        this.#keyword("SET");
        const assignments: Array<{ column: string; expression: Expression }> = [];
        for (;;) {
          const column = this.#identifier();
          this.#operator("=");
          const expression = recordDeclaredTypes
            ? this.#updateAssignmentValue()
            : this.#expression();
          if (hasAggregate(expression)) {
            throw new TypeError("Aggregate functions are not allowed in MERGE assignments");
          }
          assignments.push({ column, expression });
          if (!this.#punctuation(",")) break;
        }
        if (new Set(assignments.map((entry) => entry.column)).size !== assignments.length) {
          throw new TypeError("MERGE assignments must set each column once");
        }
        branches.push({
          when: "matched",
          ...(condition === undefined ? {} : { condition }),
          action: { kind: "update", assignments },
        });
        continue;
      }
      this.#keyword("INSERT");
      const columns: string[] = [];
      if (this.#punctuation("(")) {
        for (;;) {
          columns.push(this.#identifier());
          if (!this.#punctuation(",")) break;
        }
        this.#expectPunctuation(")");
      }
      this.#keyword("VALUES");
      this.#expectPunctuation("(");
      const values: Expression[] = [];
      for (;;) {
        values.push(recordDeclaredTypes ? this.#updateAssignmentValue() : this.#expression());
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
      if (columns.length > 0 && columns.length !== values.length) {
        throw new TypeError("MERGE INSERT values must match its column list");
      }
      branches.push({
        when: "not-matched",
        ...(condition === undefined ? {} : { condition }),
        action: { kind: "insert", columns, values },
      });
    }
    if (branches.length === 0) throw new TypeError("MERGE needs at least one WHEN clause");
    if (this.#isKeyword("RETURNING")) {
      throw new TypeError("MERGE does not support RETURNING; read the rows back with a SELECT");
    }
    this.#take("eof");
    const statement: CompiledStatement = { kind: "merge", table, alias, source, on, branches };
    this.legacy?.resolveStatementExactNumericConstants(statement);
    return statement;
  }

  #updateStatement(): CompiledStatement {
    this.#keyword("UPDATE");
    const table = this.#identifier();
    const alias = this.#mutationAlias("SET");
    this.#keyword("SET");
    const assignments: Array<{ column: string; expression: Expression }> = [];
    for (;;) {
      if (this.#punctuation("(")) {
        // The row-value form, SET (a, b) = (x, y) or = ROW(x, y): one assignment per column.
        const columns: string[] = [];
        for (;;) {
          columns.push(this.#mutationTargetColumn(table, alias));
          if (!this.#punctuation(",")) break;
        }
        this.#expectPunctuation(")");
        this.#operator("=");
        if (this.#isKeyword("ROW")) this.#keyword("ROW");
        this.#expectPunctuation("(");
        if (recordDeclaredTypes && this.#queryAhead()) {
          assignments.push(
            ...rowAssignments(columns, this.#subqueryBody(), this.nextDerivedSequence),
          );
          if (!this.#punctuation(",")) break;
          continue;
        }
        if (this.#isKeyword("SELECT") || this.#isKeyword("WITH") || this.#isKeyword("VALUES")) {
          throw new TypeError(
            "UPDATE SET (columns) = (SELECT …) is not supported; assign each column its own scalar subquery",
          );
        }
        const values: Expression[] = [];
        for (;;) {
          values.push(this.#updateAssignmentValue());
          if (!this.#punctuation(",")) break;
        }
        this.#expectPunctuation(")");
        if (values.length !== columns.length) {
          throw new TypeError(
            `UPDATE SET assigns ${String(columns.length)} columns from ${String(values.length)} values`,
          );
        }
        columns.forEach((column, index) => {
          const expression = values[index];
          if (expression !== undefined) assignments.push({ column, expression });
        });
      } else {
        const column = this.#mutationTargetColumn(table, alias);
        this.#operator("=");
        assignments.push({ column, expression: this.#updateAssignmentValue() });
      }
      if (!this.#punctuation(",")) break;
    }
    if (new Set(assignments.map(({ column }) => column)).size !== assignments.length) {
      throw new TypeError("UPDATE assignments must set each column once");
    }
    const from = this.#mutationSources("FROM");
    if (from !== undefined)
      assertDistinctSourceNames([from.base, ...from.joins], alias ?? this.#entryName(table));
    const predicates = this.#mutationPredicates();
    return {
      kind: "update",
      table,
      ...(alias === undefined ? {} : { alias }),
      assignments,
      predicates,
      ...(from === undefined ? {} : { from }),
      ...this.#returningClause(table, alias, from),
    };
  }

  /**
   * One UPDATE assignment's value: an expression, or the bare keyword DEFAULT, which stands for
   * the column's catalog default and is resolved once the statement meets its table.
   */
  #updateAssignmentValue(): Expression {
    const token = this.#peek();
    if (token.kind === "identifier" && token.quoted !== true && this.#isKeyword("DEFAULT")) {
      this.#keyword("DEFAULT");
      return { kind: "column", reference: UPDATE_DEFAULT_MARKER };
    }
    const expression = this.#expression();
    if (hasAggregate(expression)) {
      throw new TypeError("Aggregate functions are not allowed in UPDATE assignments");
    }
    if (containsWindow(expression)) {
      throw misplacedWindow(
        [expression],
        new TypeError("Window functions are not allowed in UPDATE assignments"),
      );
    }
    return expression;
  }

  /** `FROM sources` after UPDATE's SET list, or `USING sources` after DELETE's target. */
  #mutationSources(keyword: "FROM" | "USING"): MutationSources | undefined {
    if (!this.#isKeyword(keyword)) return undefined;
    this.#keyword(keyword);
    const groupConditions: Expression[] = [];
    const recordedScopes: RecordedJoinScope[] = [];
    const { base, joins } = this.#joinedSources([], groupConditions, recordedScopes);
    recordJoinScopes(base, recordedScopes);
    return { base, joins, predicates: groupConditions.flatMap(splitCondition) };
  }

  #deleteStatement(): CompiledStatement {
    this.#keyword("DELETE");
    this.#keyword("FROM");
    const table = this.#identifier();
    const alias = this.#mutationAlias("WHERE", "USING", "RETURNING");
    const from = this.#mutationSources("USING");
    if (from !== undefined)
      assertDistinctSourceNames([from.base, ...from.joins], alias ?? this.#entryName(table));
    const predicates = this.#mutationPredicates();
    return {
      kind: "delete",
      table,
      ...(alias === undefined ? {} : { alias }),
      predicates,
      ...(from === undefined ? {} : { from }),
      ...this.#returningClause(table, alias, from),
    };
  }

  /**
   * `UPDATE t AS u` / `DELETE FROM t u`: PostgreSQL's mutation alias. A bare identifier that is
   * not one of the clause keywords that may follow the table is the alias.
   */
  #mutationAlias(...clauses: string[]): string | undefined {
    if (this.#isKeyword("AS")) {
      this.#keyword("AS");
      return this.#entryName(this.#identifier());
    }
    const token = this.#peek();
    if (token.kind !== "identifier") return undefined;
    if (token.quoted !== true && clauses.includes(token.text.toUpperCase())) return undefined;
    return this.#entryName(this.#identifier());
  }

  /** An assignment target, optionally qualified by the table or its alias (`SET u.total = …`). */
  #mutationTargetColumn(table: string, alias: string | undefined): string {
    const first = this.#identifier();
    if (!this.#punctuation(".")) return first;
    if (first !== table && this.#entryName(first) !== alias) {
      throw new TypeError(`SET qualifier must name the target table: ${alias ?? table}`);
    }
    return this.#identifier();
  }

  #mutationPredicates(): Array<{
    left: Expression;
    operator: PredicateOperator;
    right: Expression;
  }> {
    const predicates: Array<{
      left: Expression;
      operator: PredicateOperator;
      right: Expression;
    }> = [];
    if (this.#isKeyword("WHERE")) {
      this.#keyword("WHERE");
      for (const predicate of splitCondition(this.#expression())) {
        if (hasAggregate(predicate.left) || hasAggregate(predicate.right)) {
          throw new TypeError("Aggregate functions are not allowed in mutation predicates");
        }
        predicates.push(predicate);
      }
    }
    return predicates;
  }

  #insertValue(label: string): InsertValue {
    if (this.#isKeyword("DEFAULT")) {
      this.#keyword("DEFAULT");
      return { default: true };
    }
    const expression = this.#expression();
    // A bare placeholder stays a slot; the batch write binds it later. Placeholders nested in
    // arithmetic would need expression retention through the batch path, so they stay rejected.
    if (expression.kind === "parameter") return { parameter: expression.index };
    // Lowering types every value itself: nothing is evaluated with the current engine's numbers.
    if (
      recordDeclaredTypes &&
      expressionColumns(expression).length === 0 &&
      !hasAggregate(expression)
    ) {
      return {
        expression:
          this.legacy !== undefined
            ? this.legacy.resolveStatementExpression(expression)
            : expression,
      };
    }
    if (containsParameter(expression)) {
      throw new TypeError(`${label} take a bare ? placeholder or a constant expression`);
    }
    if (hasAggregate(expression) || expressionColumns(expression).length > 0) {
      const [column] = expressionColumns(expression);
      if (recordDeclaredTypes && !hasAggregate(expression) && column !== undefined) {
        const dot = column.indexOf(".");
        throw new TypeError(
          dot === -1
            ? `column "${column}" does not exist`
            : `missing FROM-clause entry for table "${column.slice(0, dot)}"`,
        );
      }
      throw new TypeError(
        recordDeclaredTypes
          ? "aggregate functions are not allowed in VALUES"
          : `${label} must be constant expressions`,
      );
    }
    if (this.legacy === undefined) return { expression };
    // A scalar subquery is a value the statement reads when it runs, like the statement clock.
    const needsExecution = (value: Expression): boolean =>
      value.kind === "subquery" ||
      value.kind === "exists" ||
      (value.kind === "call" &&
        (statementDatetimeNames.has(value.name) ||
          value.name === "NEXTVAL" ||
          value.name === "CURRVAL" ||
          volatileScalarFunctionNames.has(value.name))) ||
      childExpressions(value).some(needsExecution);
    if (needsExecution(expression)) {
      return { expression: this.legacy.resolveStatementExpression(expression) };
    }
    return asQueryValue(this.legacy.evaluate(this.legacy.resolveStatementExpression(expression)));
  }

  /** The index of the parenthesis that closes each opening one, by token index. */
  #closingParentheses: ReadonlyMap<number, number> | undefined;

  #closing(open: number): number | undefined {
    if (this.#closingParentheses === undefined) {
      const closing = new Map<number, number>();
      const opened: number[] = [];
      this.tokens.forEach((token, index) => {
        if (token.kind !== "punctuation") return;
        if (token.text === "(") opened.push(index);
        else if (token.text === ")") {
          const start = opened.pop();
          if (start !== undefined) closing.set(start, index);
        }
      });
      this.#closingParentheses = closing;
    }
    return this.#closingParentheses.get(open);
  }

  #wordAt(index: number): string {
    const token = this.tokens[index];
    return token?.kind === "identifier" && token.quoted !== true ? token.text.toUpperCase() : "";
  }

  /**
   * Whether a query starts here, inside a parenthesis that is already read. Any number of extra
   * parentheses may stand around the query or around its first member; each of them must hold a
   * query and nothing else, which tells `((SELECT 1) UNION SELECT 2)` from `((SELECT 1) + 2)`.
   */
  #queryAhead(): boolean {
    let start = this.#index;
    const opens = (index: number): boolean => {
      const token = this.tokens[index];
      return token?.kind === "punctuation" && token.text === "(";
    };
    while (opens(start)) start += 1;
    const word = this.#wordAt(start);
    if (word === "VALUES" ? !opens(start + 1) : !queryWords.has(word) && !this.#atTable(start))
      return false;
    for (let open = start - 1; open >= this.#index; open -= 1) {
      const close = this.#closing(open);
      if (close === undefined) return false;
      const after = this.tokens[close + 1];
      if (after?.kind === "punctuation" && after.text === ")") continue;
      if (!afterQueryMember.has(this.#wordAt(close + 1))) return false;
    }
    return true;
  }

  /** Whether the `(` ahead opens a query, not a list of names. */
  #parenthesizedQueryAhead(): boolean {
    if (this.#peek().text !== "(") return false;
    this.#index += 1;
    try {
      return this.#queryAhead();
    } finally {
      this.#index -= 1;
    }
  }

  /** Whether `TABLE name` starts at token `index`: a query, `SELECT * FROM name`. */
  #atTable(index: number): boolean {
    return this.#wordAt(index) === "TABLE" && this.tokens[index + 1]?.kind === "identifier";
  }

  /** Reads `TABLE name` as `SELECT * FROM name`. It takes no alias and none of SELECT's clauses. */
  #expandTable(): void {
    const table = this.#peek();
    let end = this.#index + 2;
    while (this.tokens[end]?.text === "." && this.tokens[end]?.kind === "punctuation") end += 2;
    const after = this.tokens[end];
    const closed =
      after === undefined ||
      after.kind === "eof" ||
      (after.kind === "punctuation" && after.text === ")") ||
      afterQueryMember.has(this.#wordAt(end)) ||
      ["ON", "RETURNING", "WITH"].includes(this.#wordAt(end));
    if (!closed) throw new TypeError(`syntax error at or near "${after.text}"`);
    this.tokens.splice(
      this.#index,
      1,
      { ...table, text: "SELECT" },
      { ...table, kind: "operator", text: "*" },
      { ...table, text: "FROM" },
    );
    this.#closingParentheses = undefined;
  }

  /** Whether the parenthesis just read opens a subquery. 0.x reads one plain SELECT there. */
  #atSubquery(): boolean {
    return recordDeclaredTypes ? this.#queryAhead() : this.#isKeyword("SELECT");
  }

  /** The query of a subquery whose opening parenthesis is read, and its closing parenthesis. */
  #subqueryBody(label = "(subquery)"): CompiledQuery {
    const block = recordDeclaredTypes ? this.#queryExpression(label) : this.#selectBlock(label);
    this.#expectPunctuation(")");
    return block;
  }

  /**
   * `(query) ORDER BY … LIMIT …`: the clauses belong to the query inside the parentheses, whose
   * columns they may name (PostgreSQL's insertSelectOptions), so they move into them.
   */
  #moveTailInside(): void {
    const close = this.#closing(this.#index);
    if (close === undefined || !queryTailWords.has(this.#wordAt(close + 1))) return;
    let end = close + 1;
    for (; end < this.tokens.length; end += 1) {
      const token = this.tokens[end];
      if (token === undefined || token.kind === "eof") break;
      if (token.kind !== "punctuation") continue;
      if (token.text === ")") break;
      if (token.text === "(") end = this.#closing(end) ?? end;
    }
    const [closing] = this.tokens.splice(close, 1);
    if (closing !== undefined) this.tokens.splice(end - 1, 0, closing);
    this.#closingParentheses = undefined;
  }

  #unionMember(
    sql: string,
    member: boolean,
  ): { block: CompiledQuery; parenthesized: boolean; values?: true } {
    if (this.#peek().kind === "punctuation" && this.#peek().text === "(") {
      if (recordDeclaredTypes && !member) this.#moveTailInside();
      this.#expectPunctuation("(");
      const block =
        !recordDeclaredTypes && this.#isKeyword("VALUES")
          ? this.#valuesBlock()
          : this.#queryExpression(sql);
      this.#expectPunctuation(")");
      return { block, parenthesized: true };
    }
    if (this.#isKeyword("VALUES")) {
      return { block: this.#valuesBlock(), parenthesized: false, values: true };
    }
    if (recordDeclaredTypes && this.#atTable(this.#index)) this.#expandTable();
    this.#compoundMember = member;
    return { block: this.#selectBlock(sql), parenthesized: false };
  }

  #orderByClause(): CompiledQuery["orderBy"] {
    const orderBy: CompiledQuery["orderBy"] = [];
    if (this.#isKeyword("ORDER")) {
      this.#keyword("ORDER");
      this.#keyword("BY");
      for (;;) {
        const expression = this.#expression();
        let direction: "asc" | "desc" = "asc";
        let explicitDirection = false;
        if (this.#isKeyword("DESC")) {
          this.#keyword("DESC");
          direction = "desc";
          explicitDirection = true;
        } else if (this.#isKeyword("ASC")) {
          this.#keyword("ASC");
          explicitDirection = true;
        }
        let nulls: "first" | "last" | undefined;
        if (this.#isKeyword("NULLS")) {
          this.#keyword("NULLS");
          if (this.#isKeyword("FIRST")) {
            this.#keyword("FIRST");
            nulls = "first";
          } else {
            this.#keyword("LAST");
            nulls = "last";
          }
        }
        const entry = { expression, direction, ...(nulls === undefined ? {} : { nulls }) };
        if (explicitDirection) explicitOrderDirections.add(entry);
        orderBy.push(entry);
        if (!this.#punctuation(",")) break;
      }
    }
    return orderBy;
  }

  #limitClause(): { limit?: number; limitParameter?: number } {
    if (this.#isKeyword("LIMIT")) {
      this.#keyword("LIMIT");
      // LIMIT ALL is PostgreSQL's spelling of no limit.
      if (this.#isKeyword("ALL")) {
        this.#keyword("ALL");
        return {};
      }
      if (this.#peek().kind === "parameter") {
        const parameter = this.#parameterExpression();
        return { limitParameter: parameter.index };
      }
      const limit = this.#rowCount("LIMIT");
      return limit === null ? {} : { limit };
    }
    return {};
  }

  /**
   * The constant row count of a LIMIT, FETCH FIRST or OFFSET. PostgreSQL reads it as a bigint: a
   * fraction rounds, and NULL is no bound (null here). 0.x takes an integer within its own range.
   */
  #rowCount(clause: "LIMIT" | "OFFSET"): number | null {
    if (!recordDeclaredTypes) {
      const count = Number(this.#take("number").text);
      return clause === "LIMIT" ? validateLimit(count) : validateOffset(count);
    }
    if (this.#isKeyword("NULL")) {
      this.#keyword("NULL");
      return null;
    }
    const sign = this.#peek();
    const negative = sign.kind === "operator" && sign.text === "-";
    if (negative || (sign.kind === "operator" && sign.text === "+")) this.#index += 1;
    const token = this.#take("number");
    const count = Math.round(Number(token.text));
    // 2^63 - 1 and 2^63 are one double, so the digits decide between them.
    if (count > 2 ** 63 || (count === 2 ** 63 && token.text !== "9223372036854775807"))
      throw new TypeError("bigint out of range");
    // No table holds more rows than the largest exact number. `#tailClauses` refuses a negative one.
    return Math.min(count, Number.MAX_SAFE_INTEGER) * (negative ? -1 : 1);
  }

  /** The standard fetch clause: FETCH FIRST|NEXT [n] ROW|ROWS ONLY, a spelling of LIMIT. */
  #fetchClause(): { limit?: number; limitParameter?: number; limitWithTies?: boolean } {
    if (!this.#isKeyword("FETCH")) return {};
    this.#keyword("FETCH");
    if (this.#isKeyword("FIRST")) this.#keyword("FIRST");
    else this.#keyword("NEXT");
    let result: { limit?: number; limitParameter?: number; limitWithTies?: boolean } = { limit: 1 };
    if (this.#peek().kind === "parameter") {
      const parameter = this.#parameterExpression();
      result = { limitParameter: parameter.index };
    } else if (!this.#isKeyword("ROW") && !this.#isKeyword("ROWS")) {
      const limit = this.#rowCount("LIMIT");
      result = limit === null ? {} : { limit };
    }
    if (this.#isKeyword("ROWS")) this.#keyword("ROWS");
    else this.#keyword("ROW");
    // F866: WITH TIES keeps every row that ties with the last one under the ORDER BY.
    if (this.#isKeyword("WITH")) {
      this.#keyword("WITH");
      this.#keyword("TIES");
      if (result.limit === undefined && result.limitParameter === undefined)
        throw new TypeError("row count cannot be null in FETCH FIRST ... WITH TIES clause");
      return { ...result, limitWithTies: true };
    }
    this.#keyword("ONLY");
    return result;
  }

  #offsetClause(): { offset?: number; offsetParameter?: number } {
    if (!this.#isKeyword("OFFSET")) return {};
    this.#keyword("OFFSET");
    let result: { offset?: number; offsetParameter?: number };
    if (this.#peek().kind === "parameter") {
      const parameter = this.#parameterExpression();
      result = { offsetParameter: parameter.index };
    } else {
      const offset = this.#rowCount("OFFSET");
      result = offset === null ? {} : { offset };
    }
    // The standard allows OFFSET n ROW[S].
    if (this.#isKeyword("ROWS")) this.#keyword("ROWS");
    else if (this.#isKeyword("ROW")) this.#keyword("ROW");
    return result;
  }

  /**
   * `FOR UPDATE | NO KEY UPDATE | SHARE | KEY SHARE [OF table, …] [NOWAIT | SKIP LOCKED]`: row
   * locks are not acquired. Retain the strongest clause that reaches a relation so a read-only
   * transaction can refuse it, as PostgreSQL does.
   */
  #lockingClause(sources: true | TableSource[]): RowLocking | undefined {
    let local: RowLocking | undefined;
    while (this.#isKeyword("FOR")) {
      this.#keyword("FOR");
      let strength: RowLocking;
      if (this.#isKeyword("UPDATE")) {
        this.#keyword("UPDATE");
        strength = "UPDATE";
      } else if (this.#isKeyword("SHARE")) {
        this.#keyword("SHARE");
        strength = "SHARE";
      } else if (this.#isKeyword("NO")) {
        this.#keyword("NO");
        this.#keyword("KEY");
        this.#keyword("UPDATE");
        strength = "NO KEY UPDATE";
      } else if (this.#isKeyword("KEY")) {
        this.#keyword("KEY");
        this.#keyword("SHARE");
        strength = "KEY SHARE";
      } else {
        throw new TypeError(`Expected UPDATE or SHARE after FOR, found ${this.#peek().text}`);
      }
      const targets: string[] = [];
      if (this.#isKeyword("OF")) {
        this.#keyword("OF");
        do targets.push(this.#entryName(this.#identifier()));
        while (this.#punctuation(","));
      }
      // An outer lock propagates through FROM subqueries, but never through CTE references.
      const locks =
        sources === true ||
        sources.some(
          (source) =>
            (targets.length === 0 || targets.includes(source.alias)) &&
            sourceLocksRelation(source, this.#cteReferences, isNoFromSource),
        );
      if (locks) {
        local = strongestRowLock([local, strength]);
        this.rowLocking = strongestRowLock([this.rowLocking, strength]);
      }
      if (this.#isKeyword("NOWAIT")) this.#keyword("NOWAIT");
      else if (this.#isKeyword("SKIP")) {
        this.#keyword("SKIP");
        this.#keyword("LOCKED");
      }
    }
    return local;
  }

  /** LIMIT/OFFSET in either dialect order: LIMIT n [OFFSET m], or OFFSET m [FETCH FIRST ...]. */
  #tailClauses(): BlockTail {
    if (!recordDeclaredTypes)
      return this.#isKeyword("LIMIT")
        ? { ...this.#limitClause(), ...this.#offsetClause() }
        : { ...this.#offsetClause(), ...this.#fetchClause() };
    // PostgreSQL takes the two clauses in either order, each in either spelling.
    const rowLimit = () => (this.#isKeyword("LIMIT") ? this.#limitClause() : this.#fetchClause());
    const tail: BlockTail = this.#isKeyword("OFFSET")
      ? { ...this.#offsetClause(), ...rowLimit() }
      : { ...rowLimit(), ...this.#offsetClause() };
    if (tail.offset !== undefined && tail.offset < 0)
      throw new TypeError("OFFSET must not be negative");
    if (tail.limit !== undefined && tail.limit < 0)
      throw new TypeError("LIMIT must not be negative");
    return tail;
  }

  #selectBlock(sql: string): CompiledQuery {
    const enclosingWindows = this.#namedWindows;
    this.#namedWindows = this.#scanNamedWindows();
    try {
      if (recordDeclaredTypes) {
        // PostgreSQL also checks the definitions no OVER names, before any OVER that extends one.
        // A `?` in a definition is numbered where the definition is used.
        const placeholders = this.#positionalParameters;
        for (const { start } of this.#namedWindows.values()) this.#windowAt(start);
        this.#positionalParameters = placeholders;
      }
      return this.#selectBlockBody(sql);
    } finally {
      this.#namedWindows = enclosingWindows;
    }
  }

  /**
   * Finds this block's `WINDOW name AS (...)` definitions before its select list parses, since
   * `OVER name` in the select list refers forward to them (T620). Each name maps to the token
   * span of its definition, which `#overClause` re-enters when it meets the reference.
   */
  #scanNamedWindows(): Map<string, { start: number; end: number }> {
    const windows = new Map<string, { start: number; end: number }>();
    let depth = 0;
    for (let index = this.#index; index < this.tokens.length; index += 1) {
      const token = this.tokens[index];
      if (token === undefined || token.kind === "eof") break;
      if (token.kind === "punctuation" && token.text === "(") depth += 1;
      else if (token.kind === "punctuation" && token.text === ")") {
        if (depth === 0) break;
        depth -= 1;
      }
      if (depth !== 0 || token.kind !== "identifier" || token.quoted === true) continue;
      const keyword = token.text.toUpperCase();
      // A set operator ends this block; anything past it belongs to another one.
      if (keyword === "UNION" || keyword === "INTERSECT" || keyword === "EXCEPT") break;
      if (keyword !== "WINDOW") continue;
      let cursor = index + 1;
      for (;;) {
        const name = this.tokens[cursor];
        const as = this.tokens[cursor + 1];
        const open = this.tokens[cursor + 2];
        if (
          name?.kind !== "identifier" ||
          as?.kind !== "identifier" ||
          as.text.toUpperCase() !== "AS" ||
          open?.kind !== "punctuation" ||
          open.text !== "("
        ) {
          throw new TypeError("WINDOW takes name AS (window specification)");
        }
        let inner = 1;
        let end = cursor + 3;
        while (end < this.tokens.length && inner > 0) {
          const scan = this.tokens[end];
          if (scan?.kind === "punctuation" && scan.text === "(") inner += 1;
          if (scan?.kind === "punctuation" && scan.text === ")") inner -= 1;
          end += 1;
        }
        if (inner !== 0) throw new TypeError("Unterminated WINDOW specification");
        if (windows.has(name.text)) throw new TypeError(`Duplicate window name: ${name.text}`);
        windows.set(name.text, { start: cursor + 2, end });
        const next = this.tokens[end];
        if (next?.kind !== "punctuation" || next.text !== ",") break;
        cursor = end + 1;
      }
      break;
    }
    return windows;
  }

  #selectBlockBody(sql: string): CompiledQuery {
    // Captured and cleared first, so a derived table or subquery inside this block parses its
    // own tail: only the member's outermost SELECT leaves the compound's clauses alone.
    const compoundMember = this.#compoundMember;
    this.#compoundMember = false;
    this.selectBlocks += 1;
    this.#keyword("SELECT");
    let distinct = false;
    let distinctOn: Expression[] | undefined;
    if (this.#isKeyword("DISTINCT")) {
      this.#keyword("DISTINCT");
      if (this.#isKeyword("ON")) {
        // PostgreSQL's DISTINCT ON (exprs): the first row of each group in ORDER BY order.
        this.#keyword("ON");
        this.#expectPunctuation("(");
        distinctOn = this.#expressionList();
        this.#expectPunctuation(")");
      } else {
        distinct = true;
      }
    } else if (this.#isKeyword("ALL")) {
      // SELECT ALL names the default: every row, duplicates kept.
      this.#keyword("ALL");
    }
    const select = this.#selectList();
    let base: TableSource;
    let joins: JoinPlan[] = [];
    // ON conditions that join a parenthesized join group to the sources before it. An inner
    // join's condition filters the product, so they become WHERE predicates.
    const groupConditions: Expression[] = [];
    const recordedScopes: RecordedJoinScope[] = [];
    if (this.#isKeyword("FROM")) {
      this.#keyword("FROM");
      ({ base, joins } = this.#joinedSources(select, groupConditions, recordedScopes));
      recordJoinScopes(base, recordedScopes);
    } else {
      // A FROM-less SELECT evaluates its expressions over the one-row dual source.
      if (select.some((item) => item.expression.kind === "wildcard")) {
        throw new TypeError("SELECT * requires a FROM clause");
      }
      base = noFromSource();
    }
    const predicates: Predicate[] = groupConditions.flatMap(splitCondition);
    if (this.#isKeyword("WHERE")) {
      this.#keyword("WHERE");
      predicates.push(...splitCondition(this.#expression()));
    }
    const groupBy: Expression[] = [];

    let groupingSets: Expression[][] | undefined;
    if (this.#isKeyword("GROUP")) {
      this.#keyword("GROUP");
      this.#keyword("BY");
      // The three words are not reserved: alone each names a column.
      const follower = this.tokens[this.#index + 1]?.text.toUpperCase();
      if (
        (this.#isKeyword("GROUPING") && follower === "SETS") ||
        ((this.#isKeyword("ROLLUP") || this.#isKeyword("CUBE")) && follower === "(")
      ) {
        groupingSets = this.#groupingSets();
      } else {
        groupBy.push(...this.#expressionList());
      }
    }
    const having: Predicate[] = [];
    if (this.#isKeyword("HAVING")) {
      this.#keyword("HAVING");
      having.push(...splitCondition(this.#expression()));
    }
    if (this.#isKeyword("WINDOW")) {
      // The definitions were read before the select list; here they only have to be stepped over.
      this.#keyword("WINDOW");
      for (;;) {
        this.#identifier();
        this.#keyword("AS");
        const definition = this.#namedWindows.get(this.tokens[this.#index - 2]?.text ?? "");
        this.#index = definition?.end ?? this.#index;
        if (!this.#punctuation(",")) break;
      }
    }
    const orderBy = compoundMember ? [] : this.#orderByClause();
    const tail = compoundMember ? {} : this.#tailClauses();
    const locking = compoundMember ? undefined : this.#lockingClause([base, ...joins]);
    if (distinctOn !== undefined) {
      return withRowLock(
        this.#distinctOnBlock(
          sql,
          distinctOn,
          { base, joins, select, predicates, groupBy, having, orderBy, groupingSets },
          tail,
        ),
        locking,
      );
    }
    return withRowLock(
      assembleBlock(
        {
          sql,
          base,
          joins,
          select,
          distinct,
          predicates,
          groupBy,
          having,
          orderBy,
          ...tail,
          ...(groupingSets === undefined ? {} : { groupingSets }),
        },
        this.nextDerivedSequence,
      ),
      locking,
    );
  }

  /**
   * `SELECT DISTINCT ON (k) … ORDER BY k, rest` keeps the first row of each `k` group in that
   * order — PostgreSQL's spelling of "one row per key". It lowers to the standard form: the
   * block computes ROW_NUMBER() OVER (PARTITION BY k ORDER BY rest) beside its outputs, and an
   * outer block keeps the rows numbered 1 and applies the ORDER BY, LIMIT, and OFFSET. Ordering
   * expressions that are not outputs ride along as hidden columns, and an output alias named in
   * ORDER BY orders the window by the expression it labels, since a window cannot see aliases.
   */
  #distinctOnBlock(
    sql: string,
    distinctOn: Expression[],
    parts: {
      base: TableSource;
      joins: JoinPlan[];
      select: SelectItem[];
      predicates: Predicate[];
      groupBy: Expression[];
      having: Predicate[];
      orderBy: CompiledQuery["orderBy"];
      groupingSets: Expression[][] | undefined;
    },
    tail: Omit<SelectTail, "orderBy">,
  ): CompiledQuery {
    // An integer constant in DISTINCT ON or ORDER BY is a select-list position (PostgreSQL), so
    // it names that item's output here, before the window and the outer block are built.
    const position = (expression: Expression, clause: string): Expression => {
      if (!parts.select.some((item) => item.expression.kind === "wildcard"))
        selectListPosition(expression, clause, parts.select.length);
      if (
        expression.kind !== "literal" ||
        typeof expression.value !== "number" ||
        !Number.isInteger(expression.value)
      )
        return expression;
      // A position needs the select list's width, which `*` only has after schema binding; read
      // as a constant it would be one partition (one row). Refused, as plain ORDER BY is.
      if (parts.select.some((item) => item.expression.kind === "wildcard"))
        throw new TypeError(`${clause} positions cannot be used with SELECT *; name the columns`);
      const item = parts.select[expression.value - 1];
      if (item === undefined)
        throw new TypeError(`${clause} position ${String(expression.value)} is not in select list`);
      return columnNamed(item.alias);
    };
    distinctOn = distinctOn.map((expression) => position(expression, "DISTINCT ON"));
    parts = {
      ...parts,
      orderBy: parts.orderBy.map((order) => ({
        ...order,
        expression: position(order.expression, "ORDER BY"),
      })),
    };
    const rowNumberAlias = mint("distinct on row");
    const innerSelect: SelectItem[] = [...parts.select];
    const aliased = new Map(
      parts.select
        .filter((item) => item.expression.kind !== "wildcard")
        .map((item) => [item.alias, item.expression] as const),
    );
    // The window sees the block's own columns and expressions, not the output aliases. An alias
    // that labels a column is replaced too: `a AS b … ORDER BY b` orders by `a`, even when the
    // block has a column called `b`.
    const windowExpression = (expression: Expression): Expression => {
      const name = bareName(expression);
      return (name === undefined ? undefined : aliased.get(name)) ?? expression;
    };
    assertDistinctOnLeadsOrder(distinctOn, parts.orderBy, parts.select, windowExpression);
    const outerOrderBy: CompiledQuery["orderBy"] = [];
    parts.orderBy.forEach((order, index) => {
      const expression = order.expression;
      const name = bareName(expression);
      const output =
        name !== undefined
          ? parts.select.find((item) => item.alias === name)
          : parts.select.find(
              (item) =>
                item.expression.kind !== "wildcard" &&
                encodeQueryIdentity(item.expression) === encodeQueryIdentity(expression),
            );
      let alias = output?.alias;
      if (alias === undefined) {
        alias = mint("distinct on order", index);
        innerSelect.push({ expression, alias });
      }
      outerOrderBy.push({ ...order, expression: columnNamed(alias) });
    });
    innerSelect.push({
      expression: {
        kind: "window",
        name: "ROW_NUMBER",
        partitionBy: distinctOn.map(windowExpression),
        orderBy: parts.orderBy.map((order) => ({
          ...order,
          expression: windowExpression(order.expression),
        })),
      },
      alias: rowNumberAlias,
    });
    // A constant that no key names is the outer block's own item, not a column of the derived
    // table: what takes the query's rows (INSERT, a set operation) still sees it untyped.
    const keys = distinctOn.map((key) => encodeQueryIdentity(windowExpression(key)));
    const late = new Set(
      parts.select.filter(
        ({ expression, alias }) =>
          (expression.kind === "literal" || expression.kind === "parameter") &&
          !keys.includes(encodeQueryIdentity(expression)) &&
          !outerOrderBy.some(
            (order) => order.expression.kind === "column" && order.expression.reference === alias,
          ),
      ),
    );
    const inner = assembleBlock(
      {
        sql: "(distinct on)",
        base: parts.base,
        joins: parts.joins,
        select: innerSelect.filter((item) => !late.has(item)),
        distinct: false,
        predicates: parts.predicates,
        groupBy: parts.groupBy,
        having: parts.having,
        orderBy: [],
        ...(parts.groupingSets === undefined ? {} : { groupingSets: parts.groupingSets }),
      },
      this.nextDerivedSequence,
    );
    const outerAlias = mint("distinct on");
    const outerSelect: SelectItem[] = parts.select.map((item) =>
      item.expression.kind === "wildcard" || late.has(item)
        ? item
        : rowSelectItem(item, { expression: columnNamed(item.alias) }),
    );
    return assembleBlock(
      {
        sql,
        base: this.#derivedSource(inner, outerAlias),
        joins: [],
        select: outerSelect,
        distinct: false,
        predicates: [
          {
            left: { kind: "column", reference: rowNumberAlias },
            operator: "=",
            right: { kind: "literal", value: 1 },
          },
        ],
        groupBy: [],
        having: [],
        orderBy: outerOrderBy,
        ...tail,
      },
      this.nextDerivedSequence,
    );
  }

  /** GROUPING SETS ((a,b),(a),()), ROLLUP(a,b), or CUBE(a,b), expanded to grouping lists. */
  #groupingSets(): Expression[][] {
    if (this.#isKeyword("GROUPING")) {
      this.#keyword("GROUPING");
      this.#keyword("SETS");
      this.#expectPunctuation("(");
      const sets: Expression[][] = [];
      for (;;) {
        this.#expectPunctuation("(");
        const set: Expression[] = [];
        if (!this.#punctuation(")")) {
          set.push(...this.#expressionList());
          this.#expectPunctuation(")");
        }
        sets.push(set);
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
      return sets;
    }
    const cube = this.#isKeyword("CUBE");
    this.#keyword(cube ? "CUBE" : "ROLLUP");
    this.#expectPunctuation("(");
    const columns = this.#expressionList();
    this.#expectPunctuation(")");
    if (columns.length === 0) throw new TypeError("ROLLUP/CUBE take at least one expression");
    if (cube) {
      if (columns.length > 5) {
        throw new TypeError("CUBE supports at most 5 expressions (32 grouping sets)");
      }
      const sets: Expression[][] = [];
      if (copyMeterActive()) {
        chargeSlotArrays(Array.from({ length: 1 << columns.length }, (_, mask) => bitCount(mask)));
        // Each column is lowered again in every set that keeps it: 2^(n-1) of them.
        for (const column of columns) chargeSubtree(column, 1 << (columns.length - 1));
      }
      for (let mask = (1 << columns.length) - 1; mask >= 0; mask -= 1) {
        sets.push(columns.filter((_, index) => (mask & (1 << index)) !== 0));
      }
      return sets;
    }
    const sets: Expression[][] = [];
    // Every prefix is its own array: quadratic in the column count, so meter it before building.
    if (copyMeterActive()) {
      chargeSlotArrays(Array.from({ length: columns.length + 1 }, (_, length) => length));
      // Each column is lowered again in every prefix that keeps it: column i in n - i of them.
      columns.forEach((column, index) => {
        chargeSubtree(column, columns.length - index);
      });
    }
    for (let length = columns.length; length >= 0; length -= 1) {
      sets.push(columns.slice(0, length));
    }
    return sets;
  }

  /**
   * A FROM list: the first source and its join chain, flattened into the base and the joins
   * the executors take in order. A parenthesized join group — `( t AS a CROSS JOIN t AS b )` —
   * is the same chain inside parentheses, so it splices in flat: as the first source, or as
   * the operand of a comma, CROSS JOIN, or INNER JOIN, whose ON condition then filters the
   * product through `groupConditions`.
   */
  #joinedSources(
    select: readonly SelectItem[],
    groupConditions: Expression[],
    recordedScopes: RecordedJoinScope[],
  ): { base: TableSource; joins: JoinPlan[]; rightJoins: number } {
    const first = this.#joinOperand(select, groupConditions, recordedScopes, true);
    let base = first.base;
    const joins: JoinPlan[] = [...first.joins];
    let rightJoins = first.rightJoins;
    let windowBase = first.base;
    let windowAliases = [base.alias, ...first.joins.map((join) => join.alias)];
    let hasComma = false;
    const commas: JoinPlan[] = [];
    /** The condition of a join to a function that reads the sources to its left. */
    const rowsJoin = (source: TableSource, on?: Expression): Expression | undefined => {
      const document = this.#rowsDocuments.get(source);
      if (document === undefined) return undefined;
      this.#rowsDocuments.delete(source);
      const visibleAliases = [base.alias, ...joins.map((join) => join.alias)];
      recordedScopes.push({ expr: document, visibleAliases, hoisted: true });
      return rowsCondition(document, on);
    };
    const productWith = (source: TableSource): JoinPlan => {
      const on = rowsJoin(source);
      return on === undefined ? crossJoinPlan(source) : { ...crossJoinPlan(source), on };
    };
    const rejectRightNestedOuter = (operand: {
      joins: readonly JoinPlan[];
      rightJoins: number;
    }): void => {
      if (operand.joins.some((join) => join.full === true) || operand.rightJoins > 0) {
        throw new TypeError("Right-nested FULL or RIGHT JOIN is not supported");
      }
    };
    while (
      this.#symbolAhead(",") ||
      this.#isKeyword("NATURAL") ||
      this.#isKeyword("JOIN") ||
      this.#isKeyword("INNER") ||
      this.#isKeyword("LEFT") ||
      this.#isKeyword("RIGHT") ||
      this.#isKeyword("FULL") ||
      this.#isKeyword("CROSS")
    ) {
      if (this.#punctuation(",")) {
        // F041-07: a comma between table references is a cross join, and in PostgreSQL starts a
        // fresh FROM-item scope (subsequent JOIN ... ON cannot see items before the comma).
        hasComma = true;
        const operand = this.#joinOperand(select, groupConditions, recordedScopes);
        rejectRightNestedOuter(operand);
        const entry = productWith(operand.base);
        commas.push(entry);
        joins.push(entry, ...operand.joins);
        rightJoins += operand.rightJoins;
        windowBase = operand.base;
        windowAliases = [operand.base.alias, ...operand.joins.map((join) => join.alias)];
        continue;
      }
      if (this.#isKeyword("CROSS")) {
        this.#keyword("CROSS");
        this.#keyword("JOIN");
        const operand = this.#joinOperand(select, groupConditions, recordedScopes);
        rejectRightNestedOuter(operand);
        joins.push(productWith(operand.base), ...operand.joins);
        rightJoins += operand.rightJoins;
        windowAliases.push(operand.base.alias, ...operand.joins.map((join) => join.alias));
        continue;
      }
      let kind: JoinPlan["kind"] = "inner";
      let right = false;
      let full = false;
      let natural = false;
      if (this.#isKeyword("NATURAL")) {
        // F401-01: the join columns are the names both sides share, which only the catalog
        // knows; the join carries the marker until an execution entry resolves it.
        this.#keyword("NATURAL");
        natural = true;
      }
      if (this.#isKeyword("INNER")) this.#keyword("INNER");
      else if (this.#isKeyword("LEFT")) {
        this.#keyword("LEFT");
        kind = "left";
      } else if (this.#isKeyword("RIGHT")) {
        this.#keyword("RIGHT");
        right = true;
        rightJoins += 1;
      } else if (this.#isKeyword("FULL")) {
        this.#keyword("FULL");
        kind = "left";
        full = true;
      }
      if (this.#isKeyword("OUTER")) this.#keyword("OUTER");
      this.#keyword("JOIN");
      if (hasComma && (full || right)) {
        throw new TypeError("Right-nested FULL or RIGHT JOIN is not supported");
      }
      if (groupConditions.length > 0 && (full || right)) {
        throw new TypeError(
          "FULL or RIGHT JOIN after a parenthesized join with ON is not supported",
        );
      }
      const operand = this.#joinOperand(select, groupConditions, recordedScopes);
      if (operand.group) {
        // Flattening keeps an inner join's answer: its ON filters the product. An outer,
        // NATURAL, or USING join reads the group as one side, which a flat chain cannot say.
        if (natural || right || full || kind === "left") {
          throw new TypeError(
            "A parenthesized join can only follow a comma, CROSS JOIN, or INNER JOIN",
          );
        }
        rejectRightNestedOuter(operand);
        if (this.#isKeyword("USING")) {
          throw new TypeError("A parenthesized join takes an ON condition, not USING");
        }
        this.#keyword("ON");
        const onCondition = this.#expression();
        windowAliases.push(operand.base.alias, ...operand.joins.map((join) => join.alias));
        recordedScopes.push({
          expr: onCondition,
          visibleAliases: [...windowAliases],
          hoisted: true,
        });
        markScopedAliases(onCondition, windowAliases);
        groupConditions.push(onCondition);
        joins.push(productWith(operand.base), ...operand.joins);
        rightJoins += operand.rightJoins;
        continue;
      }
      const source = operand.base;
      if ((right || full) && this.#rowsDocuments.has(source))
        throw new TypeError(
          `invalid reference to FROM-clause entry for table in the arguments of ${source.alias}: the combining JOIN type must be INNER or LEFT for a LATERAL reference`,
        );
      const document = rowsJoin(source);
      const leftOperandAliases = [...windowAliases];
      windowAliases.push(source.alias);
      if (natural) {
        if (this.#isKeyword("ON") || this.#isKeyword("USING")) {
          throw new TypeError("A NATURAL join takes no ON or USING clause");
        }
        if (right) {
          // The RIGHT mirror below rewrites the join's sources, which the shared-column search
          // has to see; a natural right join would resolve against the wrong side.
          throw new TypeError("NATURAL RIGHT JOIN is not supported; write it as a LEFT join");
        }
        const naturalJoin: JoinPlan = {
          ...source,
          kind,
          left: { kind: "literal", value: null },
          right: { kind: "literal", value: null },
          natural: true,
          ...(document === undefined ? {} : { on: document }),
          ...(full ? { full } : {}),
        };
        markJoinLeftAliases(naturalJoin, leftOperandAliases);
        joins.push(naturalJoin);
        continue;
      }
      const using = this.#isKeyword("USING") ? this.#usingColumns() : undefined;
      const condition =
        using === undefined
          ? (this.#keyword("ON"), this.#expression())
          : usingCondition(windowBase.alias, source.alias, using);
      if (using === undefined) {
        recordedScopes.push({
          expr: condition,
          visibleAliases: [...windowAliases],
        });
        markScopedAliases(condition, windowAliases);
      }
      const merged = using === undefined ? {} : { using };
      let addedJoin: JoinPlan;
      if (condition.kind === "condition" && condition.operator === "=") {
        addedJoin = {
          ...source,
          kind,
          left: condition.left,
          right: condition.right,
          ...(document === undefined ? {} : { on: document }),
          ...(full ? { full } : {}),
          ...merged,
        };
      } else {
        // Any other boolean condition becomes a nested-loop join.
        addedJoin = {
          ...source,
          kind,
          left: { kind: "literal", value: null },
          right: { kind: "literal", value: null },
          on:
            document === undefined
              ? condition
              : { kind: "logical", operator: "and", left: document, right: condition },
          ...(full ? { full } : {}),
          ...merged,
        };
      }
      if (using === undefined) markScopedAliases(addedJoin, windowAliases);
      if (using !== undefined) markJoinLeftAliases(addedJoin, leftOperandAliases);
      joins.push(addedJoin);
      if (right) {
        // A RIGHT JOIN is the mirrored LEFT JOIN; with a single join the sources just swap.
        if (joins.length !== 1 || rightJoins !== 1) {
          throw new TypeError("RIGHT JOIN is only supported as the sole join");
        }
        if (select.some((item) => item.expression.kind === "wildcard")) {
          throw new TypeError("RIGHT JOIN cannot be combined with SELECT *");
        }
        const [only] = joins;
        if (only !== undefined) {
          const { kind: joinKind, left, right: rightSide, using, ...joinSource } = only;
          void joinKind;
          const previousBase = base;
          base = joinSource;
          // The merged USING columns are the right side's values, which is now the base: the
          // marker stays on the join, whose left owner binding finds in the new base.
          const mirrored: JoinPlan = {
            ...previousBase,
            kind: "left",
            left,
            right: rightSide,
            ...(only.on === undefined ? {} : { on: only.on }),
            ...(using === undefined ? {} : { using }),
          };
          if (using === undefined) markScopedAliases(mirrored, windowAliases);
          joins[0] = mirrored;
        }
      }
    }
    // A group's RIGHT JOIN mirrored inside its own chain still has to be the block's only join.
    if (rightJoins > 0 && joins.length !== 1) {
      throw new TypeError("RIGHT JOIN is only supported as the sole join");
    }
    assertDistinctSourceNames([base, ...joins]);
    // A comma starts a new scope for the joins after it, but not for a function's arguments. In a
    // list with such a function the recorded scopes alone check the names (42P01).
    if (!joins.some((join) => takeRowsDocument(join.on).document !== undefined))
      commas.forEach(markCommaJoinBoundary);
    return { base, joins, rightJoins };
  }

  /** One operand of a join chain: a source, or a parenthesized join group spliced in flat. */
  #joinOperand(
    select: readonly SelectItem[],
    groupConditions: Expression[],
    recordedScopes: RecordedJoinScope[],
    first = false,
  ): { base: TableSource; joins: JoinPlan[]; rightJoins: number; group: boolean } {
    const next = this.#peek();
    if (next.kind === "punctuation" && next.text === "(" && this.#parenthesizedJoinAhead()) {
      this.#expectPunctuation("(");
      const inner = this.#joinedSources(select, groupConditions, recordedScopes);
      this.#expectPunctuation(")");
      // PostgreSQL lets an alias rename a whole group; the flat chain has no name for one.
      if (this.#sourceAlias() !== undefined) {
        throw new TypeError("A parenthesized join cannot take an alias");
      }
      return { ...inner, group: true };
    }
    return { base: this.#source(first), joins: [], rightJoins: 0, group: false };
  }

  /**
   * Whether the `(` ahead opens a join group rather than a derived table. A table name inside
   * says group. A query inside — SELECT, VALUES, or WITH past any run of parentheses — is a
   * derived table when an alias follows the matching `)`, which a derived table must take and
   * a group never can; `((SELECT …) d CROSS JOIN t)` therefore reads as a group and
   * `((SELECT …) UNION (SELECT …)) d` as a derived table.
   */
  #parenthesizedJoinAhead(): boolean {
    let cursor = this.#index;
    let first = this.tokens[cursor];
    while (first?.kind === "punctuation" && first.text === "(") {
      cursor += 1;
      first = this.tokens[cursor];
    }
    if (first?.kind !== "identifier") return false;
    const keyword = first.quoted === true ? "" : first.text.toUpperCase();
    const table = recordDeclaredTypes && this.#atTable(cursor);
    if (keyword !== "SELECT" && keyword !== "VALUES" && keyword !== "WITH" && !table) return true;
    // A query right inside the parenthesis is a derived table, with or without its alias; only
    // a query one level deeper can be a group's first source.
    if (cursor === this.#index + 1) return false;
    let depth = 0;
    for (let index = this.#index; index < this.tokens.length; index += 1) {
      const token = this.tokens[index];
      if (token?.kind !== "punctuation") continue;
      if (token.text === "(") depth += 1;
      else if (token.text === ")") {
        depth -= 1;
        if (depth > 0) continue;
        const next = this.tokens[index + 1];
        if (next?.kind !== "identifier") return true;
        if (next.quoted === true || next.text.toUpperCase() === "AS") return false;
        return clauseKeywords.has(next.text.toUpperCase()) || next.text.toUpperCase() === "ON";
      }
    }
    return false;
  }

  #selectList(): SelectItem[] {
    const items: SelectItem[] = [];
    for (;;) {
      const start = this.#index;
      const token = this.#peek();
      let expression: Expression;
      if (this.parsingTypeModifiers && token.kind === "operator" && token.text === "*") {
        this.#index++;
        expression = { kind: "wildcard" };
      } else expression = this.#expression();
      let alias = this.#spelledCallName(start, expression) ?? defaultAlias(expression);
      let quotedLabel =
        recordDeclaredTypes &&
        expression.kind === "column" &&
        (identifierSource(expression)?.quoted.at(-1) ?? false);
      let explicitAlias = false;
      if (this.#isKeyword("AS")) {
        this.#keyword("AS");
        quotedLabel = recordDeclaredTypes && this.#peek().quoted === true;
        alias = this.#identifier();
        explicitAlias = true;
      } else if (this.#bareLabelAhead()) {
        // `SELECT amount total`: a label needs no AS, as in PostgreSQL and SQLite.
        quotedLabel = recordDeclaredTypes && this.#peek().quoted === true;
        alias = this.#identifier();
        explicitAlias = true;
      }
      const item = { expression, alias };
      if (!explicitAlias && alias === "expression" && expression.kind !== "column") {
        anonymousExpressionItems.add(item);
      }
      if (recordDeclaredTypes) {
        const label = quotedLabel ? alias : alias.toLowerCase();
        rememberRowOutputName(expression, label);
        rememberRowOutputName(item, label);
      }
      items.push(item);
      if (!this.#punctuation(",")) break;
    }
    for (const item of items) {
      if (item.expression.kind === "list") {
        throw new TypeError("A row constructor is only allowed in a comparison or IN list");
      }
    }
    // A qualified wildcard has no single output name until expansion resolves its columns.
    numberRepeatedOutputs(
      items.filter(
        (item) => item.expression.kind !== "wildcard" || item.expression.table === undefined,
      ),
    );
    return items;
  }

  /**
   * The output name PostgreSQL gives a select item that is one function call: the function's
   * name as written, whatever the call compiles to. `ARRAY_AGG(id)` is `array_agg`,
   * `POSITION('a' IN s)` is `position`, `ROW_NUMBER() OVER w` is `row_number`, and
   * `COUNT(*)::int` is `count`, so a row read by those keys finds its value. Anything after
   * the call other than FILTER, WITHIN GROUP, OVER, or a `::` cast makes it an expression.
   */
  #spelledCallName(start: number, expression: Expression): string | undefined {
    const head = this.tokens[start];
    const open = this.tokens[start + 1];
    if (head?.kind !== "identifier" || open?.kind !== "punctuation" || open.text !== "(") {
      return undefined;
    }
    if (head.quoted !== true && ["CAST", "NOT"].includes(head.text.toUpperCase())) {
      return undefined;
    }
    const end = this.#index;
    const closing = (index: number): number => {
      let depth = 0;
      for (let at = index; at < end; at += 1) {
        const token = this.tokens[at];
        if (token?.kind !== "punctuation") continue;
        if (token.text === "(") depth += 1;
        else if (token.text === ")" && --depth === 0) return at + 1;
      }
      return end + 1;
    };
    let at = closing(start + 1);
    while (at < end) {
      const token = this.tokens[at];
      const word = token?.kind === "identifier" && token.quoted !== true ? token.text : "";
      const next = this.tokens[at + 1];
      if (word.toUpperCase() === "FILTER" && next?.text === "(") {
        at = closing(at + 1);
      } else if (
        word.toUpperCase() === "WITHIN" &&
        next?.text.toUpperCase() === "GROUP" &&
        this.tokens[at + 2]?.text === "("
      ) {
        at = closing(at + 2);
      } else if (word.toUpperCase() === "OVER" && next?.text === "(") {
        at = closing(at + 1);
      } else if (word.toUpperCase() === "OVER" && next?.kind === "identifier") {
        at += 2;
      } else if (
        token?.kind === "operator" &&
        token.text === "::" &&
        expression.kind === "call" &&
        (expression.name === "CAST" || expression.name === "MINNOW_ARRAY_CAST")
      ) {
        // `::` binds tighter than every operator, so a top-level CAST here casts the call.
        at = end;
      } else {
        return undefined;
      }
    }
    if (at !== end) return undefined;
    return head.quoted === true ? head.text : head.text.toLowerCase();
  }

  /**
   * Parses one WITH RECURSIVE body: `base UNION [ALL] step`, where only the step may reference
   * the CTE's own name. A body without a self-reference or UNION registers as a plain CTE.
   */
  #recursiveCte(name: string, columns?: readonly string[]): void {
    if (recordDeclaredTypes) {
      this.#nativeRecursiveCte(name, columns);
      return;
    }
    const candidate = {
      name,
      reference: mint("cte work table", name),
    };
    this.#recursiveCandidate = candidate;
    try {
      const base = this.#selectBlock("(cte)");
      // Before the step parses: it reads the working set by the declared names.
      if (columns !== undefined) renameBlockOutputs(base, columns, withQuery(name));
      if (this.#recursiveUses.has(name)) {
        throw new TypeError("A recursive CTE may only reference itself in its step member");
      }
      if (!this.#isKeyword("UNION")) {
        this.#expectPunctuation(")");
        this.#ctes.set(name, base);
        return;
      }
      this.#keyword("UNION");
      let all = false;
      if (this.#isKeyword("ALL")) {
        this.#keyword("ALL");
        all = true;
      }
      const step = this.#selectBlock("(cte step)");
      if (this.#isKeyword("UNION") || this.#isKeyword("INTERSECT") || this.#isKeyword("EXCEPT")) {
        throw new TypeError("A recursive CTE takes exactly one UNION between base and step");
      }
      this.#expectPunctuation(")");
      if (columns !== undefined) renameBlockOutputs(step, columns, withQuery(name));
      if (!this.#recursiveUses.has(name)) {
        // No self-reference: the body is an ordinary two-member compound.
        this.#ctes.set(
          name,
          compoundSelectBlock(
            "(cte)",
            [base, step],
            [all ? "union all" : "union"],
            { orderBy: [] },
            this.nextDerivedSequence,
          ),
        );
        return;
      }
      this.#recursiveCtes.set(name, { reference: candidate.reference, base, step, all });
    } finally {
      this.#recursiveCandidate = undefined;
    }
  }

  /** The same for next/: any query expression, split and checked as PostgreSQL does. */
  #nativeRecursiveCte(name: string, columns?: readonly string[]): void {
    const outer = this.#recursiveCandidate;
    const reference = mint("cte work table", name, this.nextDerivedSequence());
    const candidate = { name, reference, references: 0, outer };
    this.#recursiveCandidate = candidate;
    try {
      const body = this.#queryExpression("(cte)");
      this.#expectPunctuation(")");
      if (candidate.references === 0) {
        if (columns !== undefined) renameBlockOutputs(body, columns, withQuery(name));
        this.#ctes.set(name, body);
        return;
      }
      const { base, step, all } = splitRecursiveBody(
        name,
        reference,
        body,
        candidate.references,
        this.nextDerivedSequence,
      );
      if (columns !== undefined) renameBlockOutputs(base, columns, withQuery(name));
      const recursive = { name, reference, base, step, all };
      if (!planHasPendingSelectShapes(base)) nameRecursiveColumns(recursive);
      this.#recursiveCtes.set(name, recursive);
    } finally {
      this.#recursiveCandidate = outer;
    }
  }

  /** VALUES (…), (…) desugars into FROM-less selects over dual, unioned with UNION ALL. */
  #valuesBlock(): CompiledQuery {
    this.#keyword("VALUES");
    const blocks: CompiledQuery[] = [];
    let width: number | undefined;
    for (;;) {
      this.#expectPunctuation("(");
      const row: Expression[] = [];
      for (;;) {
        row.push(this.#expression());
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
      if (row.some((expression) => expression.kind === "wildcard")) {
        throw new TypeError("VALUES rows take scalar expressions");
      }
      if (width === undefined) width = row.length;
      else if (row.length !== width) throw new TypeError("VALUES rows must share one width");
      blocks.push({
        sql: "(values)",
        base: noFromSource(),
        joins: [],
        select: row.map((expression, index) => ({
          expression,
          alias: `column${String(index + 1)}`,
        })),
        predicates: [],
        groupBy: [],
        having: [],
        orderBy: [],
      });
      if (!this.#punctuation(",")) break;
    }
    const first = blocks[0];
    if (blocks.length === 1 && first !== undefined) return first;
    const list = compoundSelectBlock(
      "(values)",
      blocks,
      blocks.slice(1).map(() => "union all" as const),
      { orderBy: [] },
      this.nextDerivedSequence,
    );
    if (recordDeclaredTypes && list.base.union !== undefined) list.base.union.values = true;
    return list;
  }

  /** Renames a derived table's output columns from an AS alias(name, ...) list. */
  #applyColumnAliases(derived: CompiledQuery, alias: string): void {
    renameBlockOutputs(derived, this.#columnAliases(), `table "${alias}"`);
  }

  /** The column list of `USING (a, b)`. */
  #usingColumns(): string[] {
    this.#keyword("USING");
    this.#expectPunctuation("(");
    return this.#columnAliases();
  }

  /** `a, b)`: a list of column names whose opening parenthesis is already read. */
  #columnAliases(): string[] {
    const names: string[] = [];
    for (;;) {
      names.push(this.#identifier());
      if (!this.#punctuation(",")) break;
    }
    this.#expectPunctuation(")");
    return names;
  }

  /** Documents that read the sources to their left, until the source's join takes them. */
  readonly #rowsDocuments = new Map<TableSource, Expression>();

  /** `jsonb_array_elements(document) [WITH ORDINALITY] [AS] x (a, b)`, after its name. */
  #jsonRowsSource(name: string, first: boolean): TableSource {
    const fn = jsonRowsFunctions.get(name);
    if (fn === undefined) throw new TypeError(`Unknown function: ${name}`);
    this.#expectPunctuation("(");
    const args = this.#punctuation(")") ? [] : this.#expressionList();
    const [argument] = args;
    if (args.length > 0) this.#expectPunctuation(")");
    if (argument === undefined || args.length > 1 || argument.kind === "list")
      throw new TypeError(`${name} takes 1 arguments`);
    if (hasAggregate(argument))
      throw new TypeError("aggregate functions are not allowed in functions in FROM");
    if (containsWindow(argument))
      throw new TypeError("window functions are not allowed in functions in FROM");
    let ordinality = false;
    if (this.#isKeyword("WITH")) {
      this.#keyword("WITH");
      this.#keyword("ORDINALITY");
      ordinality = true;
    }
    const alias = this.#sourceAlias();
    const names = alias !== undefined && this.#punctuation("(") ? this.#columnAliases() : [];
    const source = jsonRowsSource(
      fn,
      alias ?? name.toLowerCase(),
      names,
      ordinality,
      this.nextDerivedSequence(),
      noFromSource,
    );
    source.alias = this.#entryName(source.alias);
    // A constant or a parameter takes the document's type, as an argument of this function does.
    const document: Expression = untypedOperand(argument)
      ? {
          kind: "call",
          name: "CAST",
          arguments: [argument, { kind: "literal", value: fn.binary ? "jsonb" : "json" }],
        }
      : argument;
    const readsRows = expressionColumns(argument).length > 0 || containsSubquery(argument);
    if (first || !readsRows) setRowsDocument(source, document);
    else this.#rowsDocuments.set(source, document);
    return source;
  }

  #source(first = false): TableSource {
    if (this.#punctuation("(")) {
      const derived =
        !recordDeclaredTypes && this.#isKeyword("VALUES")
          ? this.#valuesBlock()
          : this.#queryExpression("(derived)");
      this.#expectPunctuation(")");
      const alias = this.#derivedAlias("A derived table");
      if (this.#punctuation("(")) this.#applyColumnAliases(derived, alias);
      return this.#derivedSource(derived, alias);
    }
    let tableToken = this.#peek();
    let table = this.#identifier();
    let lateral = tableToken.quoted !== true && table.toUpperCase() === "LATERAL";
    if (lateral && recordDeclaredTypes && jsonRowsFunctions.has(this.#peek().text.toUpperCase())) {
      // A function in FROM may read the sources to its left with or without the word.
      lateral = false;
      tableToken = this.#peek();
      table = this.#identifier();
    }
    if (lateral) {
      this.#expectPunctuation("(");
      const derived = this.#queryExpression("(lateral)");
      this.#expectPunctuation(")");
      const alias = this.#derivedAlias("A LATERAL derived table");
      if (this.#punctuation("(")) {
        this.#applyColumnAliases(derived, alias);
      }
      return { ...this.#derivedSource(derived, alias), lateral: true };
    }
    if (this.#symbolAhead("(")) {
      // Two row-producing sources the executors have no operator for; both parse far enough to
      // say so, rather than failing on the punctuation that follows.
      const upper = table.toUpperCase();
      if (recordDeclaredTypes && tableToken.quoted !== true && jsonRowsFunctions.has(upper))
        return this.#jsonRowsSource(upper, first);
      if (upper === "UNNEST") {
        this.#expectPunctuation("(");
        const operand = this.#expression();
        this.#expectPunctuation(")");
        // A cast of the constructor to T[] is each member's cast to T.
        const cast = operand.kind === "call" && operand.name === "MINNOW_ARRAY_CAST";
        const array = cast ? operand.arguments[0] : operand;
        const element = cast ? operand.arguments[1] : undefined;
        if (array?.kind !== "call" || array.name !== "ARRAY")
          throw new TypeError("UNNEST currently requires an ARRAY constructor");
        if (
          array.arguments.some(
            (argument) =>
              expressionColumns(argument).length > 0 ||
              hasAggregate(argument) ||
              containsWindow(argument),
          )
        )
          throw new TypeError("UNNEST ARRAY members cannot refer to table rows");
        let ordinality = false;
        if (this.#isKeyword("WITH")) {
          this.#keyword("WITH");
          this.#keyword("ORDINALITY");
          ordinality = true;
        }
        const alias = this.#sourceAlias() ?? "unnest";
        const blocks = (
          array.arguments.length === 0
            ? [{ kind: "literal", value: null } satisfies Expression]
            : array.arguments
        ).map((member, index): CompiledQuery => ({
          sql: "(unnest row)",
          base: noFromSource(),
          joins: [],
          select: [
            {
              expression:
                element === undefined
                  ? member
                  : { kind: "call", name: "CAST", arguments: [member, element] },
              alias,
            },
            ...(ordinality
              ? [
                  {
                    expression: { kind: "literal" as const, value: index + 1 },
                    alias: "ordinality",
                  },
                ]
              : []),
          ],
          predicates: [],
          groupBy: [],
          having: [],
          orderBy: [],
          ...(array.arguments.length === 0 ? { limit: 0 } : {}),
        }));
        const derived =
          blocks.length === 1
            ? blocks[0]
            : compoundSelectBlock(
                "(unnest)",
                blocks,
                blocks.slice(1).map(() => "union all"),
                { orderBy: [] },
                this.nextDerivedSequence,
              );
        if (derived === undefined) throw new TypeError("UNNEST requires an ARRAY constructor");
        if (this.#punctuation("(")) this.#applyColumnAliases(derived, alias);
        return this.#derivedSource(derived, alias);
      }
      if (upper === "GENERATE_SERIES") {
        this.#expectPunctuation("(");
        const args = this.#expressionList();
        this.#expectPunctuation(")");
        const alias = this.#sourceAlias() ?? "generate_series";
        let column = alias;
        if (this.#punctuation("(")) {
          column = this.#identifier();
          this.#expectPunctuation(")");
        }
        return generateSeriesSource(
          args,
          this.#entryName(alias),
          column,
          this.nextDerivedSequence,
          this.legacy,
        );
      }
      if (upper === "JSON_TABLE") {
        this.#expectPunctuation("(");
        const document = this.#expression();
        if (
          containsParameter(document) ||
          expressionColumns(document).length > 0 ||
          hasAggregate(document)
        ) {
          throw new TypeError("JSON_TABLE currently requires a constant document");
        }
        this.#expectPunctuation(",");
        const rowPath = this.#take("string").text;
        this.#keyword("COLUMNS");
        this.#expectPunctuation("(");
        const columns: Array<{
          name: string;
          type: SqlColumnType;
          integer?: true;
          sqlDomain?: SqlDomain;
          declaredTypeName?: DeclaredNumericTypeName;
          declaredLength?: DeclaredTextLength;
          withoutTimeZone?: true;
          path: string;
        }> = [];
        for (;;) {
          const name = this.#identifier();
          const columnType = this.#columnType();
          const error = typeModifierError(columnType.sqlDomain);
          if (error !== undefined) throw error;
          this.#keyword("PATH");
          columns.push({ name, ...columnType, path: this.#take("string").text });
          if (!this.#punctuation(",")) break;
        }
        this.#expectPunctuation(")");
        this.#expectPunctuation(")");
        const alias = this.#sourceAlias() ?? (this.legacy === undefined ? "json_table" : undefined);
        if (alias === undefined) throw new TypeError("JSON_TABLE requires an alias");
        const derived =
          this.legacy !== undefined
            ? this.legacy.jsonTable(document, rowPath, columns, this.nextDerivedSequence)
            : nativeJsonTableBlock(document, rowPath, columns, this.nextDerivedSequence);
        return this.#derivedSource(derived, alias);
      }
    }
    let candidate = this.#recursiveCandidate;
    while (candidate !== undefined && candidate.name !== table) candidate = candidate.outer;
    if (candidate !== undefined && candidate.reference !== null) {
      this.#recursiveUses.add(table);
      if (candidate.references !== undefined) candidate.references++;
      const parsedAlias = this.#sourceAlias();
      const recSource: TableSource = {
        table: candidate.reference,
        alias: this.#entryName(parsedAlias ?? table),
        ...(recordDeclaredTypes ? { workTable: true as const } : {}),
      };
      if (recordDeclaredTypes && this.#punctuation("("))
        recSource.workColumns = this.#columnAliases();
      markWrittenAlias(recSource, parsedAlias);
      return recSource;
    }
    const parsedAlias = this.#sourceAlias();
    const alias = this.#entryName(parsedAlias ?? table);
    const cte = this.#ctes.get(table);
    if (cte !== undefined) {
      this.#cteRefCounts.set(cte, (this.#cteRefCounts.get(cte) ?? 0) + 1);
      this.rowLocking = strongestRowLock([this.rowLocking, cte.rowLocking]);
      const shared = this.#sharedCtes.get(cte);
      if (shared !== undefined) return this.#sharedCteSource(shared, table, parsedAlias);
      const source = clonePlanTreeBudgeted(
        cte,
        this.#cteCloneBudget,
        tableToken.start,
        Math.max(1, tableToken.end - tableToken.start),
      );
      this.#cteReferences.add(source);
      if (this.#symbolAhead("(")) {
        this.#expectPunctuation("(");
        this.#applyColumnAliases(source, alias);
      }
      const derived = this.#derivedSource(source, alias);
      const reads = this.#cteReads.get(cte);
      if (reads !== undefined) reads.whole ||= (this.#cteRefCounts.get(cte) ?? 0) > 1;
      markCteReads(derived, reads);
      markWrittenAlias(derived, parsedAlias);
      return derived;
    }
    const recursive = this.#recursiveCtes.get(table);
    if (recursive !== undefined) {
      this.#cteRefCounts.set(recursive.base, (this.#cteRefCounts.get(recursive.base) ?? 0) + 1);
      this.rowLocking = strongestRowLock([
        this.rowLocking,
        recursive.base.rowLocking,
        recursive.step.rowLocking,
      ]);
      const shared = this.#sharedCtes.get(recursive.base);
      if (shared !== undefined) return this.#sharedCteSource(shared, table, parsedAlias);
      const recSource: TableSource = {
        table: mint("recursive source", this.nextDerivedSequence(), table),
        alias,
        recursive: clonePlanTreeBudgeted(
          recursive,
          this.#cteCloneBudget,
          tableToken.start,
          Math.max(1, tableToken.end - tableToken.start),
        ),
      };
      if (recordDeclaredTypes && this.#punctuation("("))
        recSource.columnAliases = this.#columnAliases();
      markWrittenAlias(recSource, parsedAlias);
      return recSource;
    }
    if (this.#symbolAhead("(")) {
      // E051-09: `FROM t AS y(a, b)` renames the table's columns positionally. The names are
      // kept on the source because the table's own column order is only known at execution.
      this.#expectPunctuation("(");
      const columnAliases = this.#columnAliases();
      if (volatileRelations?.has(table) === true) this.#volatileCte = true;
      const aliasedSource: TableSource = { table, alias, columnAliases };
      if (recordDeclaredTypes && tableToken.quoted === true)
        rememberIdentifierSource(aliasedSource, [table], [true]);
      markWrittenAlias(aliasedSource, parsedAlias);
      return aliasedSource;
    }
    if (volatileRelations?.has(table) === true) this.#volatileCte = true;
    const plainSource: TableSource = { table, alias };
    if (recordDeclaredTypes && tableToken.quoted === true)
      rememberIdentifierSource(plainSource, [table], [true]);
    markWrittenAlias(plainSource, parsedAlias);
    return plainSource;
  }

  /** A reference to a volatile CTE: like a table's, whose rows the statement computes once. */
  #sharedCteSource(cte: SharedCte, name: string, parsedAlias: string | undefined): TableSource {
    const source: TableSource = {
      table: cte.name,
      alias: this.#entryName(parsedAlias ?? name),
      cte,
    };
    if (this.#punctuation("(")) source.columnAliases = this.#columnAliases();
    markWrittenAlias(source, parsedAlias);
    return source;
  }

  /**
   * The precision of `CURRENT_TIMESTAMP(3)`. The clock has milliseconds, so 3 digits and more say
   * nothing new; fewer would have to round it.
   */
  #clockPrecision(name: string): void {
    const token = this.#peek();
    const digits =
      token.kind === "number" ? integerInput(token.numericSource ?? token.text, 32) : 0;
    if (typeof digits !== "bigint") throw new TypeError("Expected integer precision");
    this.#index++;
    if (digits < 3n)
      throw new TypeError(
        `${name}(${String(digits)}) is not supported: the smallest precision is 3 (milliseconds)`,
      );
  }

  /** A column label written without AS: an identifier that no clause or operator can claim. */
  #bareLabelAhead(): boolean {
    const token = this.#peek();
    if (token.kind !== "identifier") return false;
    return token.quoted === true || !bareLabelStopWords.has(token.text.toUpperCase());
  }

  #sourceAlias(): string | undefined {
    if (this.#isKeyword("AS")) {
      this.#keyword("AS");
      return this.#identifier();
    }
    const next = this.#peek();
    // A quoted word is a name, whatever it spells.
    if (
      next.kind === "identifier" &&
      (next.quoted === true ||
        (!clauseKeywords.has(next.text.toUpperCase()) && !this.#isKeyword("ON")))
    ) {
      return this.#identifier();
    }
    return undefined;
  }

  /** The alias of a query in FROM. PostgreSQL lets it be left out: no name reaches it then. */
  #derivedAlias(source: string): string {
    const alias = this.#sourceAlias();
    if (alias !== undefined) return alias;
    if (!recordDeclaredTypes) throw new TypeError(`${source} requires an alias`);
    return mint("unnamed source", this.nextDerivedSequence());
  }

  #derivedSource(derived: CompiledQuery, alias: string): TableSource {
    return derivedTableSource(derived, this.#entryName(alias), this.nextDerivedSequence);
  }

  #expressionList(): Expression[] {
    const values = [this.#expression()];
    while (this.#punctuation(",")) values.push(this.#expression());
    return values;
  }

  // Full-precedence expression grammar: OR < AND < NOT < comparison < additive < multiplicative.
  // Comparisons are ordinary boolean-valued expressions, so parenthesized conditions, boolean
  // select items, and NOT/OR trees all share one parse path.
  #expression(): Expression {
    const terms = [this.#andExpression()];
    while (this.#isKeyword("OR")) {
      this.#keyword("OR");
      terms.push(this.#andExpression());
    }
    return joinConditions("or", terms);
  }

  #andExpression(): Expression {
    const terms = [this.#notExpression()];
    while (this.#isKeyword("AND")) {
      this.#keyword("AND");
      terms.push(this.#notExpression());
    }
    return joinConditions("and", terms);
  }

  #notExpression(): Expression {
    if (this.#isKeyword("NOT")) {
      const token = this.#peek();
      this.#keyword("NOT");
      this.#expressionDepth += 1;
      try {
        this.#checkExpressionDepth(token);
        return { kind: "not", operand: this.#notExpression() };
      } finally {
        this.#expressionDepth -= 1;
      }
    }
    return this.#comparisonExpression();
  }

  /**
   * Field-wise expansion of a row comparison (F641). Equality is the conjunction of the field
   * equalities and inequality their disjunction; the ordering operators compare
   * lexicographically, each field deciding only when every earlier field is equal.
   */
  #rowComparison(
    operator: ComparisonOperator,
    left: Expression[],
    right: Expression[],
  ): Expression {
    if (left.length !== right.length) {
      throw new TypeError("Compared rows must have the same number of fields");
    }
    for (const side of [left, right]) {
      if (side.some((field) => field.kind === "list")) {
        throw new TypeError("Row constructors cannot nest");
      }
    }
    const pair = (index: number, op: ComparisonOperator): Expression => ({
      kind: "condition",
      operator: op,
      left: copyLowered(left[index] ?? { kind: "literal", value: null }),
      right: copyLowered(right[index] ?? { kind: "literal", value: null }),
    });
    if (operator === "=" || operator === "!=" || operator === "<>") {
      const join = operator === "=" ? "and" : "or";
      return left
        .map((_, index) => pair(index, operator))
        .reduce((accumulated, condition) => ({
          kind: "logical",
          operator: join,
          left: accumulated,
          right: condition,
        }));
    }
    const strict: ComparisonOperator = operator === "<" || operator === "<=" ? "<" : ">";
    const lexicographic = (index: number): Expression => {
      // The final field decides with the original operator, so <= and >= stay inclusive.
      if (index === left.length - 1) return pair(index, operator);
      return {
        kind: "logical",
        operator: "or",
        left: pair(index, strict),
        right: {
          kind: "logical",
          operator: "and",
          left: pair(index, "="),
          right: lexicographic(index + 1),
        },
      };
    };
    return lexicographic(0);
  }

  /**
   * The predicates a row constructor may head: `IS [NOT] NULL`, a comparison against another
   * row, and `IN` over a list of rows. `R IS NOT NULL` is true when every field is non-null,
   * which is why it is built directly rather than as the negation of `R IS NULL`.
   */
  #rowPredicate(row: Expression & { kind: "list" }): Expression {
    const fields = row.items;
    const conjunction = (operator: PredicateOperator): Expression =>
      fields
        .map<Expression>((field) => ({
          kind: "condition",
          operator,
          left: field,
          right: { kind: "literal", value: null },
        }))
        .reduce((accumulated, condition) => ({
          kind: "logical",
          operator: "and",
          left: accumulated,
          right: condition,
        }));
    if (this.#isKeyword("IS")) {
      this.#keyword("IS");
      if (this.#isKeyword("NOT")) {
        this.#keyword("NOT");
        this.#keyword("NULL");
        return conjunction("IS NOT NULL");
      }
      this.#keyword("NULL");
      return conjunction("IS NULL");
    }
    let negated = false;
    if (this.#isKeyword("NOT")) {
      this.#keyword("NOT");
      negated = true;
    }
    if (this.#isKeyword("IN")) {
      this.#keyword("IN");
      this.#expectPunctuation("(");
      if (recordDeclaredTypes && this.#queryAhead())
        return {
          kind: "condition",
          operator: negated ? "NOT IN" : "IN",
          left: row,
          right: { kind: "subquery", block: this.#subqueryBody() },
        };
      const items = this.#expressionList();
      this.#expectPunctuation(")");
      const comparisons = items.map((item) => {
        if (item.kind !== "list") throw new TypeError("A row IN list takes row constructors");
        return this.#rowComparison("=", fields, item.items);
      });
      // Build a balanced OR tree (depth O(log n)) while preserving exact left-to-right order so
      // long composite-key IN lists from ORMs never hit stack limits during cloning or lowering.
      const buildBalancedOr = (start: number, end: number): Expression => {
        if (end - start === 1) return comparisons[start] ?? { kind: "literal", value: false };
        const mid = (start + end) >> 1;
        return {
          kind: "logical",
          operator: "or",
          left: buildBalancedOr(start, mid),
          right: buildBalancedOr(mid, end),
        };
      };
      const membership = buildBalancedOr(0, comparisons.length);
      return negated ? { kind: "not", operand: membership } : membership;
    }
    if (negated) throw new TypeError("Expected IN after NOT");
    const token = this.#peek();
    if (
      token.kind !== "operator" ||
      !["=", "!=", "<>", ">", ">=", "<", "<="].includes(token.text)
    ) {
      throw new TypeError("A row constructor takes a comparison, IN, or IS NULL");
    }
    const operator = this.#comparison();
    if (
      recordDeclaredTypes &&
      (this.#isKeyword("ANY") || this.#isKeyword("SOME") || this.#isKeyword("ALL"))
    )
      return this.#quantifiedComparison(operator, row);
    const right = this.#additive();
    if (right.kind !== "list") throw new TypeError("A row comparison takes a row on both sides");
    return this.#rowComparison(operator, fields, right.items);
  }

  /**
   * PostgreSQL's three levels between the operators and NOT (gram.y): IS binds loosest, then the
   * comparisons, then BETWEEN, IN, LIKE and SIMILAR. So `a > 3 IS NULL` is `(a > 3) IS NULL`.
   * A form that ends in a word or a parenthesis (`IS NULL`, `IN (…)`, `= ANY (…)`) is a complete
   * operand: any operator may follow it. One that ends in an operand takes no second operator of
   * its own level (`a = b = c`), which is left for the caller to refuse.
   */
  #comparisonExpression(): Expression {
    let left = this.#comparisonLevel(this.#additive());
    for (;;) {
      if (left.kind === "list") {
        if (!this.#isKeyword("IS")) return left;
        left = this.#rowPredicate(left);
      } else if (this.#isKeyword("IS")) {
        const distinct = this.#isDistinctFrom(left);
        if (distinct !== undefined) return distinct;
        left = this.#isPredicate(left);
      } else if (recordDeclaredTypes && (this.#isKeyword("ISNULL") || this.#isKeyword("NOTNULL"))) {
        const isNull = this.#isKeyword("ISNULL");
        this.#keyword(isNull ? "ISNULL" : "NOTNULL");
        left = {
          kind: "condition",
          operator: isNull ? "IS NULL" : "IS NOT NULL",
          left,
          right: { kind: "literal", value: null },
        };
      } else return left;
      left = this.#comparisonLevel(this.#operators(left, 0));
    }
  }

  /** `left IS [NOT] DISTINCT FROM right`, whose right side is a comparison, or undefined. */
  #isDistinctFrom(left: Expression): Expression | undefined {
    const word = (at: number): string => {
      const token = this.tokens[this.#index + at];
      return token?.kind === "identifier" && token.quoted !== true ? token.text.toUpperCase() : "";
    };
    const negated = word(1) === "NOT";
    if (word(negated ? 2 : 1) !== "DISTINCT") return undefined;
    this.#keyword("IS");
    if (negated) this.#keyword("NOT");
    this.#keyword("DISTINCT");
    this.#keyword("FROM");
    return {
      kind: "condition",
      operator: negated ? "IS NOT DISTINCT FROM" : "IS DISTINCT FROM",
      left,
      right: this.#comparisonLevel(this.#additive()),
    };
  }

  /** `left IS [NOT] NULL | TRUE | FALSE | UNKNOWN | JSON …`. */
  #isPredicate(left: Expression): Expression {
    this.#keyword("IS");
    let negatedIs = false;
    if (this.#isKeyword("NOT")) {
      this.#keyword("NOT");
      negatedIs = true;
    }
    if (this.#isKeyword("JSON")) {
      // T825: IS JSON [VALUE|OBJECT|ARRAY|SCALAR], optionally negated.
      this.#keyword("JSON");
      let kind = "value";
      for (const shape of ["VALUE", "OBJECT", "ARRAY", "SCALAR"] as const) {
        if (!this.#isKeyword(shape)) continue;
        this.#keyword(shape);
        kind = shape.toLowerCase();
        break;
      }
      const test: Expression = {
        kind: "call",
        name: "IS_JSON",
        arguments: [left, { kind: "literal", value: kind }],
      };
      return negatedIs ? { kind: "not", operand: test } : test;
    }
    // IS [NOT] TRUE/FALSE never return UNKNOWN, which is exactly null-safe (in)equality.
    if (this.#isKeyword("TRUE") || this.#isKeyword("FALSE")) {
      const truth = this.#isKeyword("TRUE");
      this.#keyword(truth ? "TRUE" : "FALSE");
      const right: Expression = { kind: "literal", value: truth };
      // next/'s lowering names PostgreSQL's IS TRUE errors (a side table, json-call-sources.ts).
      if (recordDeclaredTypes) rememberRewrite(1 /* truth */, right);
      return {
        kind: "condition",
        operator: negatedIs ? "IS DISTINCT FROM" : "IS NOT DISTINCT FROM",
        left,
        right,
      };
    }
    if (this.#isKeyword("UNKNOWN")) {
      this.#keyword("UNKNOWN");
      return {
        kind: "condition",
        operator: negatedIs ? "IS NOT NULL" : "IS NULL",
        left,
        right: { kind: "literal", value: null },
      };
    }
    const token = this.#peek();
    if (token.kind !== "identifier" || token.text.toUpperCase() !== "NULL") {
      throw new TypeError(`Expected NULL, found ${token.text || "end of query"}`);
    }
    this.#identifier();
    return {
      kind: "condition",
      operator: negatedIs ? "IS NOT NULL" : "IS NULL",
      left,
      right: { kind: "literal", value: null },
    };
  }

  /** `left` and the comparison that follows it, if one does. */
  #comparisonLevel(first: Expression): Expression {
    let left = first;
    const compares = (): boolean => {
      const { kind, text } = this.#peek();
      return kind === "operator" && ["=", "!=", "<>", ">", ">=", "<", "<="].includes(text);
    };
    for (;;) {
      if (left.kind === "list") {
        // A row constructor either heads a predicate here, or is one member of an IN list and
        // belongs to the enclosing comparison, which reads it as a row.
        if (compares()) return this.#rowPredicate(left);
        if (!this.#isKeyword("IN") && !this.#isKeyword("NOT")) return left;
        left = this.#operators(this.#rowPredicate(left), 0);
        continue;
      }
      left = this.#patternLevel(left);
      if (!compares()) return left;
      const operator = this.#comparison();
      if (!this.#isKeyword("ANY") && !this.#isKeyword("SOME") && !this.#isKeyword("ALL"))
        return {
          kind: "condition",
          operator,
          left,
          right: this.#patternLevel(this.#additive()),
        };
      left = this.#operators(this.#quantifiedComparison(operator, left), 0);
    }
  }

  /** `left` and the BETWEEN, IN, LIKE or SIMILAR predicates that follow it. */
  #patternLevel(first: Expression): Expression {
    let left = first;
    while (left.kind !== "list") {
      const at = this.#index;
      const next = this.#patternPredicate(left);
      if (this.#index === at) return left;
      // Only IN ends in a parenthesis of its own; the others end in an operand.
      if (next.kind !== "condition" || (next.operator !== "IN" && next.operator !== "NOT IN"))
        return next;
      left = this.#operators(next, 0);
    }
    return left;
  }

  #patternPredicate(left: Expression): Expression {
    // After a value expression, NOT can only introduce NOT BETWEEN / NOT IN / NOT LIKE.
    let negated = false;
    if (this.#isKeyword("NOT")) {
      const next = this.tokens[this.#index + 1];
      const nextWord =
        next?.kind === "identifier" && next.quoted !== true ? next.text.toUpperCase() : "";
      // In a column definition, `DEFAULT <expression> NOT NULL` ends the expression here.
      if (!["BETWEEN", "IN", "LIKE", "ILIKE", "SIMILAR"].includes(nextWord)) return left;
      this.#keyword("NOT");
      negated = true;
    }
    if (this.#isKeyword("BETWEEN")) {
      this.#keyword("BETWEEN");
      let symmetric = false;
      if (this.#isKeyword("SYMMETRIC")) {
        this.#keyword("SYMMETRIC");
        symmetric = true;
      } else if (this.#isKeyword("ASYMMETRIC")) {
        this.#keyword("ASYMMETRIC");
      }
      const lower = this.#additive();
      this.#keyword("AND");
      const upper = this.#additive();
      // BETWEEN is inclusive-range sugar; the AND here binds at comparison level by the grammar.
      // NOT BETWEEN is PostgreSQL's `a < x OR a > y` (transformAExprBetween), not NOT over the
      // range: the same rows, and the operators PostgreSQL's errors name.
      const rangeOver = (low: Expression, high: Expression): Expression => ({
        kind: "logical",
        operator: negated ? "or" : "and",
        left: {
          kind: "condition",
          operator: negated ? "<" : ">=",
          left: copyLowered(left),
          right: low,
        },
        right: {
          kind: "condition",
          operator: negated ? ">" : "<=",
          left: copyLowered(left),
          right: high,
        },
      });
      // SYMMETRIC also accepts the bounds reversed (NOT: outside both orders).
      return symmetric
        ? {
            kind: "logical",
            operator: negated ? "and" : "or",
            left: rangeOver(lower, upper),
            right: rangeOver(copyLowered(upper), copyLowered(lower)),
          }
        : rangeOver(lower, upper);
    }
    if (this.#isKeyword("IN")) {
      this.#keyword("IN");
      const operator: PredicateOperator = negated ? "NOT IN" : "IN";
      this.#expectPunctuation("(");
      if (this.#atSubquery()) {
        const block = this.#subqueryBody();
        const items = left.kind === "list" ? undefined : constantValues(block);
        const right: Expression =
          items === undefined ? { kind: "subquery", block } : { kind: "list", items };
        return { kind: "condition", operator, left, right };
      }
      const items = this.#expressionList();
      this.#expectPunctuation(")");
      if (
        items.some(
          (item) => item.kind === "wildcard" || (!recordDeclaredTypes && item.kind === "subquery"),
        )
      ) {
        throw new TypeError("IN lists accept only scalar expressions");
      }
      return { kind: "condition", operator, left, right: { kind: "list", items } };
    }
    // 0.x reads PostgreSQL's operator spellings of LIKE here; next/ reads them in `#operators`.
    const likeSpelling = this.#peek();
    const likeOperator =
      likeSpelling.kind === "operator" ? LIKE_OPERATORS.get(likeSpelling.text) : undefined;
    if (likeOperator !== undefined) {
      this.#index += 1;
      return { kind: "condition", operator: likeOperator, left, right: this.#additive() };
    }
    if (this.#isKeyword("LIKE") || this.#isKeyword("ILIKE")) {
      const insensitive = this.#isKeyword("ILIKE");
      this.#keyword(insensitive ? "ILIKE" : "LIKE");
      const operator: PredicateOperator = insensitive
        ? negated
          ? "NOT ILIKE"
          : "ILIKE"
        : negated
          ? "NOT LIKE"
          : "LIKE";
      return { kind: "condition", operator, left, ...this.#escapedPattern(0) };
    }
    if (this.#isKeyword("SIMILAR")) {
      this.#keyword("SIMILAR");
      this.#keyword("TO");
      return {
        kind: "condition",
        operator: negated ? "NOT SIMILAR TO" : "SIMILAR TO",
        left,
        ...this.#escapedPattern(1),
      };
    }
    return left;
  }

  /** `left operator ANY | SOME | ALL (…)`, from the quantifier on. */
  #quantifiedComparison(operator: ComparisonOperator, left: Expression): Expression {
    const all = this.#isKeyword("ALL");
    this.#keyword(this.#isKeyword("ANY") ? "ANY" : all ? "ALL" : "SOME");
    this.#expectPunctuation("(");
    // Kysely's fn.any(subquery) emits PostgreSQL's valid ANY((SELECT ...)) spelling.
    const operandStart = this.#index;
    let wrapped = 0;
    if (!recordDeclaredTypes) while (this.#punctuation("(")) wrapped += 1;
    if (!this.#atSubquery()) {
      this.#index = operandStart;
      const array = this.#arrayOperand();
      this.#expectPunctuation(")");
      return quantifiedArrayCondition(operator, all, left, array);
    }
    const block = this.#subqueryBody("(quantified subquery)");
    while (wrapped > 0) {
      this.#expectPunctuation(")");
      wrapped -= 1;
    }
    return {
      kind: "condition",
      operator: `${operator} ${all ? "ALL" : "ANY"}`,
      left,
      right: { kind: "subquery", block },
    };
  }

  /**
   * The array operand of ANY or ALL: an ordinary expression that evaluates to an array (an ARRAY
   * constructor, an array column). 0.x has no cast to an array type, so it reads the one form it
   * binds here, a placeholder's `$1::int[]`, as a cast of each bound member.
   */
  #arrayOperand(): Expression {
    if (
      !recordDeclaredTypes &&
      this.#peek().kind === "parameter" &&
      this.tokens[this.#index + 1]?.text === "::"
    ) {
      const parameter = this.#parameterExpression();
      this.#index += 1;
      const { value: target, ...declared } = this.#castTarget();
      if (this.#peek().text !== "[") {
        throw new TypeError("An ANY/ALL placeholder cast names an array type, as in $1::int[]");
      }
      this.#expectPunctuation("[");
      this.#expectPunctuation("]");
      return {
        kind: "call",
        name: "CAST",
        arguments: [
          parameter,
          {
            kind: "literal",
            value: target,
            ...declared,
          },
        ],
      };
    }
    return this.#additive();
  }

  #additive(minimumPrecedence = 0): Expression {
    return this.#operators(this.#primary(), minimumPrecedence);
  }

  /** The name after COLLATE. PostgreSQL's own collations are in the schema pg_catalog. */
  #collationName(): string {
    const name = this.#identifier();
    if (!recordDeclaredTypes || !this.#punctuation(".")) return name;
    const inSchema = this.#identifier();
    return name.toLowerCase() === "pg_catalog" ? inSchema : `${name}.${inSchema}`;
  }

  /** `first` and the operators above the comparisons that follow it. */
  #operators(first: Expression, minimumPrecedence: number): Expression {
    let left = first;
    // The arithmetic and || steps read last, all of them on the left spine of `left`.
    let steps = 0;
    for (;;) {
      // COLLATE binds below prefix minus (PostgreSQL's Table 4.2): the operand of `-` (read at
      // 30, next/ only) leaves it to the caller, so `-x COLLATE c` is (-x) COLLATE c.
      if (minimumPrecedence < 30 && this.#isKeyword("COLLATE")) {
        this.#keyword("COLLATE");
        left = {
          kind: "call",
          name: "MINNOW_COLLATE",
          arguments: [left, { kind: "literal", value: this.#collationName() }],
        };
        continue;
      }
      const opToken = this.#peek();
      // No placeholder follows a complete operand, so a `?` here is JSONB's key-exists operator.
      if (recordDeclaredTypes && opToken.kind === "parameter" && opToken.text === "") {
        opToken.kind = "operator";
        opToken.text = "?";
      }
      const operator = opToken.text;
      const jsonOperator = opToken.kind === "operator" ? jsonOperators.get(operator) : undefined;
      // A bracket after a complete expression is PostgreSQL's array subscript, which has no
      // other reading in this grammar — name the missing feature instead of "Expected eof".
      if (operator === "[") {
        this.#index += 1;
        const index = this.#expression();
        this.#expectPunctuation("]");
        left = { kind: "call", name: "MINNOW_ARRAY_AT", arguments: [left, index] };
        continue;
      }
      // || and the JSON arrows share PostgreSQL's loosest "any other operator" level, applying
      // left-to-right to whole arithmetic terms: `'a' || d ->> 'k'` is `('a' || d) ->> 'k'`.
      const regexOperator =
        operator === "~" || operator === "~*" || operator === "!~" || operator === "!~*";
      // An operator like any other in PostgreSQL's grammar, tighter than the word LIKE.
      const likeOperator =
        recordDeclaredTypes && opToken.kind === "operator"
          ? LIKE_OPERATORS.get(operator)
          : undefined;
      const precedence =
        operator === "::"
          ? 30
          : operator === "^"
            ? 25
            : operator === "*" || operator === "/" || operator === "%"
              ? 20
              : operator === "+" || operator === "-"
                ? 10
                : operator === "||" ||
                    operator === "->" ||
                    operator === "->>" ||
                    regexOperator ||
                    likeOperator !== undefined ||
                    jsonOperator !== undefined
                  ? 5
                  : -1;
      if (precedence < minimumPrecedence) break;
      this.#index += 1;
      if (operator === "^") {
        // Exponentiation binds above * and / and, as in PostgreSQL, associates to the left:
        // 2 ^ 3 ^ 2 is (2 ^ 3) ^ 2.
        const exponent = this.#additive(precedence + 1);
        left = { kind: "call", name: "POWER", arguments: [left, exponent] };
        continue;
      }
      if (likeOperator !== undefined) {
        const right = this.#additive(precedence + 1);
        left = { kind: "condition", operator: likeOperator, left, right };
        continue;
      }
      if (regexOperator) {
        const pattern = this.#additive(precedence + 1);
        const match: Expression = {
          kind: "call",
          name: "MINNOW_REGEX_MATCH",
          arguments: [left, pattern, { kind: "literal", value: operator.endsWith("*") ? "i" : "" }],
        };
        left = operator.startsWith("!") ? { kind: "not", operand: match } : match;
        continue;
      }
      if (operator === "::") {
        // PostgreSQL's postfix cast binds tighter than every binary operator, so it applies to
        // the term just parsed and rides the same CAST call as the standard spelling.
        left = this.#castTo(left);
        continue;
      }
      if (jsonOperator !== undefined) {
        left = {
          kind: "call",
          name: jsonOperator,
          arguments: [left, this.#additive(precedence + 1)],
        };
        continue;
      }
      if (operator === "->" || operator === "->>") {
        const key = this.#additive(precedence + 1);
        // A key fixed at compile time fails here rather than per row, like SQL/JSON paths.
        if (key.kind === "literal" && typeof key.value === "number") {
          if (!Number.isInteger(key.value)) {
            throw new TypeError(`${operator} array positions are integers`);
          }
        } else if (key.kind === "literal" && typeof key.value === "boolean") {
          throw new TypeError(`${operator} keys are member names or array positions`);
        }
        left = {
          kind: "call",
          name: operator === "->" ? "MINNOW_JSON_GET" : "MINNOW_JSON_GET_TEXT",
          arguments: [left, key],
        };
        continue;
      }
      // `placed_at + INTERVAL '1 month'`. An interval is not a value any column can hold, so it
      // never becomes an expression of its own: it is read here, where the thing it applies to is
      // already in hand, and folds into the date arithmetic DATE_ADD performs.
      if ((operator === "+" || operator === "-") && this.#intervalStep()) {
        this.#keyword("INTERVAL");
        const text = this.#take("string").text;
        const { months, milliseconds } =
          this.legacy !== undefined
            ? this.legacy.intervalLiteral(text)
            : { months: 0, milliseconds: 0 };
        const sign = operator === "-" ? -1 : 1;
        const elapsed: Expression = { kind: "literal", value: sign * milliseconds };
        if (recordDeclaredTypes)
          rememberIntervalArithmeticSource(elapsed, { text, subtract: operator === "-" });
        left = {
          kind: "call",
          name: "DATE_ADD",
          arguments: [left, { kind: "literal", value: sign * months }, elapsed],
        };
        continue;
      }
      const right = this.#additive(precedence + 1);
      const chain = asOperatorChain(left);
      if (chain !== undefined) {
        chain.arguments.push({ kind: "literal", value: operator }, right);
        continue;
      }
      steps = left.kind === "binary" ? steps + 1 : 1;
      left = { kind: "binary", operator: operator as BinaryOperator, left, right };
      if (recordDeclaredTypes && steps === FLAT_CHAIN_TERMS) left = operatorChain(left, steps);
    }
    return left;
  }

  /**
   * Whether an INTERVAL constant follows that is the whole operand of `+` or `-`. For next/,
   * `INTERVAL '1 day' * n` and `INTERVAL '1 day'::interval` are expressions of their own.
   */
  #intervalStep(): boolean {
    if (!this.#isKeyword("INTERVAL") || this.tokens[this.#index + 1]?.kind !== "string")
      return false;
    const after = this.tokens[this.#index + 2]?.text;
    return !recordDeclaredTypes || after === undefined || !/^(?:[*/%^[]|::)$/u.test(after);
  }

  #parameterExpression(): Extract<Expression, { kind: "parameter" }> {
    const token = this.#take("parameter");
    if (token.text === "") {
      if (this.#highestNumberedParameter > 0) {
        throw new TypeError("Use either ? or $n placeholders in one statement, not both");
      }
      this.#positionalParameters += 1;
      if (this.#positionalParameters > MAX_SQL_PARAMETERS) {
        throw new RangeError(
          `A SQL statement cannot exceed ${String(MAX_SQL_PARAMETERS)} parameters`,
        );
      }
      return { kind: "parameter", index: this.#positionalParameters - 1 };
    }
    if (this.#positionalParameters > 0) {
      throw new TypeError("Use either ? or $n placeholders in one statement, not both");
    }
    const number = Number(token.text);
    if (!Number.isInteger(number) || number < 1) {
      throw new TypeError(`Parameter numbers start at $1: $${token.text}`);
    }
    if (number > MAX_SQL_PARAMETERS) {
      throw new RangeError(
        `A SQL statement cannot exceed ${String(MAX_SQL_PARAMETERS)} parameters`,
      );
    }
    this.#highestNumberedParameter = Math.max(this.#highestNumberedParameter, number);
    return { kind: "parameter", index: number - 1 };
  }

  /**
   * Whether a type name and then a string follow: PostgreSQL's `type 'text'`, which is the text cast
   * to the type. DATE, TIME, TIMESTAMP and INTERVAL straight before the string have their own rules.
   */
  #atTypedConstant(): boolean {
    const head = this.#peek();
    if (head.kind !== "identifier") return false;
    const word = head.quoted === true ? "" : head.text.toUpperCase();
    let at = this.#index + 1;
    const is = (text: string): boolean => {
      const token = this.tokens[at];
      if (token?.kind !== "identifier" && token?.kind !== "punctuation") return false;
      if (token.quoted === true || token.text.toUpperCase() !== text) return false;
      at++;
      return true;
    };
    if (word === "DOUBLE") is("PRECISION");
    if (word === "CHARACTER") is("VARYING");
    if (is("(")) {
      while (this.tokens[at]?.kind === "number" || this.tokens[at]?.text === ",") at++;
      if (!is(")")) return false;
    }
    if ((word === "TIMESTAMP" || word === "TIME") && (is("WITH") || is("WITHOUT"))) {
      if (!is("TIME") || !is("ZONE")) return false;
    }
    if (this.tokens[at]?.kind !== "string") return false;
    if (at > this.#index + 1) return true;
    // `B'101'`, `X'1f'` and `N'x'` are lexical forms, not types.
    if (/^[BXN]$/u.test(word) && this.tokens[at]?.start === head.end) return false;
    return (
      !/^(?:DATE|TIME|TIMESTAMP|DATETIME|INTERVAL|CASE)$/u.test(word) &&
      !reservedModifierWord.has(word) &&
      !modifierTypeOrFunction.has(word)
    );
  }

  #typedConstant(): Expression {
    const type = this.#castTargetLiteral();
    return {
      kind: "call",
      name: "CAST",
      arguments: [{ kind: "literal", value: this.#take("string").text }, type],
    };
  }

  #primary(): Expression {
    const token = this.#peek();
    if (this.parsingTypeModifiers && (token.kind === "number" || token.kind === "parameter")) {
      // A modifier's number is lexical input to int4, not a value to evaluate. A parameter
      // is valid expression syntax, but cannot be a simple modifier.
      this.#index++;
      return { kind: "literal", value: null };
    }
    if (token.kind === "parameter") return this.#parameterExpression();
    if (token.kind === "number") {
      this.#index += 1;
      const value = Number(token.text);
      // A safe integer spelled as one is exactly itself; every other spelling — a decimal
      // point, an exponent, or digits beyond 2^53 — is a numeric constant PostgreSQL would
      // type NUMERIC. Keep its exact digits: as an annotation when the value reads back
      // identically from a number, or as a tagged exact-NUMERIC literal when it would not.
      if (!/[.eE]/.test(token.text) && Number.isSafeInteger(value)) {
        return { kind: "literal", value };
      }
      if (this.legacy === undefined) {
        if (!/^(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/u.test(token.text)) {
          throw new SqlCompileError(
            `Invalid number: ${token.text}`,
            token.start,
            token.end - token.start,
          );
        }
        if (/[.eE]/u.test(token.text) && Number.isFinite(value)) {
          return { kind: "literal", value, exactText: token.text, decimal: true };
        }
        return {
          kind: "literal",
          value: tagDomainLiteral("numeric", token.text),
          internalSqlValue: true,
          sqlDomain: { kind: "numeric" },
          exactText: token.text,
        };
      }
      let tagged: string;
      try {
        tagged = this.legacy.exactNumericLiteral(token.text);
      } catch (error) {
        throw new SqlCompileError(
          error instanceof Error ? error.message : `Invalid number: ${token.text}`,
          token.start,
          token.end - token.start,
        );
      }
      const fits = this.legacy.exactNumericAsNumber(tagged);
      if (fits !== undefined) {
        return { kind: "literal", value: fits, exactText: token.text, decimal: true };
      }
      return {
        kind: "literal",
        value: tagged,
        internalSqlValue: true,
        sqlDomain: { kind: "numeric" },
        // Lowering types an integer spelling as PostgreSQL does: bigint up to int8's range.
        ...(recordDeclaredTypes ? { exactText: token.text } : {}),
      };
    }
    if (token.kind === "string") {
      this.#index += 1;
      return { kind: "literal", value: token.text };
    }
    if (token.kind === "operator" && token.text === "-") {
      this.#index += 1;
      this.#expressionDepth += 1;
      try {
        this.#checkExpressionDepth(token);
        return {
          kind: "binary",
          operator: "*",
          left: { kind: "literal", value: -1 },
          // In PostgreSQL a postfix `::` (and a subscript) binds tighter than unary minus:
          // `-'1.5'::numeric` is -('1.5'::numeric). next/ reads it so; 0.x keeps (-x)::t.
          right: recordDeclaredTypes ? this.#additive(30) : this.#primary(),
        };
      } finally {
        this.#expressionDepth -= 1;
      }
    }
    if (token.kind === "operator" && token.text === "+") {
      // Unary plus is the identity the standard allows in front of any numeric operand.
      this.#index += 1;
      this.#expressionDepth += 1;
      try {
        this.#checkExpressionDepth(token);
        return this.#primary();
      } finally {
        this.#expressionDepth -= 1;
      }
    }
    if (token.kind === "operator" && token.text === "*" && !this.parsingTypeModifiers) {
      this.#index += 1;
      return { kind: "wildcard" };
    }
    if (this.#punctuation("(")) {
      if (this.#atSubquery()) return { kind: "subquery", block: this.#subqueryBody() };
      const expression = this.#expression();
      if (this.#symbolAhead(",")) {
        // F641: a parenthesized list of values is a row constructor. Comparisons against it
        // desugar into field-wise conditions, so no executor ever sees a row value.
        const items = [expression];
        while (this.#punctuation(",")) items.push(this.#expression());
        this.#expectPunctuation(")");
        return { kind: "list", items };
      }
      this.#expectPunctuation(")");
      return expression;
    }
    if (
      this.parsingTypeModifiers &&
      token.kind === "identifier" &&
      token.quoted !== true &&
      reservedModifierWord.has(token.text.toUpperCase())
    )
      throw new TypeError("Expected expression");
    if (recordDeclaredTypes && !this.parsingTypeModifiers && this.#atTypedConstant())
      return this.#typedConstant();
    const quotedIdentifier = this.#peek().quoted === true;
    const identifier = this.#identifier();
    const next = this.#peek();
    if (this.parsingTypeModifiers && !quotedIdentifier) {
      const keyword = this.#modifierKeywordExpression(identifier.toUpperCase());
      if (keyword !== undefined) return keyword;
    }
    if (
      this.parsingTypeModifiers &&
      (quotedIdentifier || (next.kind === "punctuation" && next.text === "."))
    ) {
      while (this.#punctuation(".")) {
        const part = this.#peek();
        if (part.kind === "operator" && part.text === "*") {
          this.#index++;
          return { kind: "wildcard", table: identifier };
        }
        this.#identifier();
      }
      return this.#punctuation("(")
        ? this.#modifierFunctionArguments()
        : { kind: "column", reference: identifier };
    }
    if (quotedIdentifier) {
      // A quoted identifier is always a plain reference — never a keyword, literal, or function.
      let reference = identifier;
      const parts = [identifier],
        quoted = [true];
      if (this.#punctuation(".")) {
        // E051-07: `"alias".*` selects one source's columns, same as the unquoted form.
        if (this.#peek().kind === "operator" && this.#peek().text === "*") {
          this.#index += 1;
          const table = this.#entryName(identifier);
          const every: Expression = { kind: "wildcard", table };
          if (recordDeclaredTypes) rememberIdentifierSource(every, [table], quoted);
          return every;
        }
        quoted.push(this.#peek().quoted === true);
        const name = this.#identifier();
        const entry = this.#entryName(identifier);
        parts.splice(0, 1, entry, name);
        reference = `${entry}.${name}`;
      }
      const result: Expression = { kind: "column", reference };
      if (recordDeclaredTypes) rememberIdentifierSource(result, parts, quoted);
      return result;
    }
    const upper = identifier.toUpperCase();
    if (upper === "TRUE" || upper === "FALSE" || upper === "NULL")
      return { kind: "literal", value: upper === "NULL" ? null : upper === "TRUE" };
    if (
      this.parsingTypeModifiers &&
      nonTextModifierKeyword.test(upper) &&
      upper !== "CURRENT_SCHEMA"
    ) {
      if (
        /^(?:CURRENT_TIME(?:STAMP)?|LOCALTIME(?:STAMP)?)$/.test(upper) &&
        this.#punctuation("(")
      ) {
        const token = this.#peek();
        if (
          token.kind !== "number" ||
          typeof integerInput(token.numericSource ?? token.text, 32) !== "bigint"
        )
          throw new TypeError("Expected integer precision");
        this.#index++;
        this.#expectPunctuation(")");
      }
      return { kind: "literal", value: null };
    }
    if (upper === "CASE") {
      this.#expressionDepth += 1;
      try {
        this.#checkExpressionDepth(token);
        let operand: Expression | undefined;
        if (!this.#isKeyword("WHEN")) operand = this.#expression();
        const branches: Array<{ when: Expression; then: Expression }> = [];
        while (this.#isKeyword("WHEN")) {
          this.#keyword("WHEN");
          let when = this.#expression();
          // The simple form CASE x WHEN v desugars to searched equality comparisons.
          if (operand !== undefined) {
            when = { kind: "condition", operator: "=", left: copyLowered(operand), right: when };
          }
          this.#keyword("THEN");
          branches.push({ when, then: this.#expression() });
        }
        if (branches.length === 0) throw new TypeError("CASE requires at least one WHEN branch");
        let otherwise: Expression | undefined;
        if (this.#isKeyword("ELSE")) {
          this.#keyword("ELSE");
          otherwise = this.#expression();
        }
        this.#keyword("END");
        return { kind: "case", branches, ...(otherwise === undefined ? {} : { otherwise }) };
      } finally {
        this.#expressionDepth -= 1;
      }
    }
    if (upper === "EXISTS" && this.#peek().text === "(") {
      this.#expectPunctuation("(");
      if (!this.parsingTypeModifiers && !this.#atSubquery())
        throw new TypeError("EXISTS requires a subquery");
      const block = this.#subqueryBody();
      // Existence needs at most one row, so cap the subquery unless it already limits itself.
      block.limit ??= 1;
      if (recordDeclaredTypes) markOfExists(block);
      return { kind: "exists", block, negated: false };
    }
    if (
      !this.parsingTypeModifiers &&
      (upper === "MATCH" || upper === "BM25") &&
      this.#symbolAhead("(")
    ) {
      // MySQL-style full-text grammar for both nodes: MATCH(col, ... | *) AGAINST 'query' is
      // the boolean document predicate, BM25(col, ... | *) AGAINST 'query' the relevance score.
      const columns = this.#ftsColumns();
      this.#keyword("AGAINST");
      const queryToken = this.#peek();
      if (queryToken.kind === "parameter") {
        const parameter = this.#parameterExpression();
        return {
          kind: "fts",
          op: upper === "MATCH" ? "match" : "bm25",
          columns,
          query: "",
          queryParameter: parameter.index,
        };
      }
      if (queryToken.kind !== "string") {
        throw new TypeError(`${upper} ... AGAINST requires a string literal or parameter query`);
      }
      this.#index += 1;
      validateFtsQuery(queryToken.text);
      return {
        kind: "fts",
        op: upper === "MATCH" ? "match" : "bm25",
        columns,
        query: queryToken.text,
      };
    }
    if (upper === "EXTRACT" && this.#peek().text === "(") {
      this.#expectPunctuation("(");
      const field = this.#identifier();
      this.#keyword("FROM");
      const operand = this.#expression();
      this.#expectPunctuation(")");
      // EXTRACT rides the call machinery: the field travels as a literal first argument.
      return {
        kind: "call",
        name: "EXTRACT",
        arguments: [{ kind: "literal", value: field.toLowerCase() }, operand],
      };
    }
    // CURRENT_DATE and its like are reserved words. NOW and the *_TIMESTAMP functions are not: they
    // are calls only with parentheses, and otherwise name a column.
    if (statementDatetimeAliases.has(upper) && (reservedClock.test(upper) || next.text === "(")) {
      // F051-06/07/08. The optional empty parentheses are the CURRENT_TIMESTAMP() spelling;
      // an explicit precision is not accepted, since the engine keeps milliseconds either way.
      if (this.#symbolAhead("(")) {
        this.#expectPunctuation("(");
        if (this.parsingTypeModifiers) return this.#modifierFunctionArguments();
        // NOW has no overload with arguments (PostgreSQL's 42883). CURRENT_DATE takes none either,
        // a syntax error below; the others take a precision.
        if (this.#peek().text !== ")" && upper === "NOW")
          throw new TypeError("NOW takes no arguments");
        if (/^(?:CURRENT_TIME|LOCALTIME)(?:STAMP)?$/u.test(upper) && this.#peek().text !== ")")
          this.#clockPrecision(upper);
        this.#expectPunctuation(")");
      }
      this.usesStatementDatetime = true;
      const call: Expression = {
        kind: "call",
        name: statementDatetimeAliases.get(upper) as ScalarFunctionName,
        arguments: [],
        ...(upper === "CLOCK_TIMESTAMP" ? { advancingClock: true as const } : {}),
      };
      // LOCALTIMESTAMP is the same instant typed as a timestamp without time zone, which only
      // its text shows: the cast carries that type, as a written TIMESTAMP cast does.
      return upper === "LOCALTIMESTAMP"
        ? {
            kind: "call",
            name: "CAST",
            arguments: [call, { kind: "literal", value: "datetime", timestamp: true }],
          }
        : call;
    }
    if (upper === "POSITION" && this.#peek().text === "(") {
      // E021-11. POSITION(sub IN str) is INSTR's argument order reversed. The needle parses
      // below the comparison level, so its IN belongs to POSITION rather than to an IN list.
      this.#expectPunctuation("(");
      const needle = this.#additive();
      this.#keyword("IN");
      const haystack = this.#expression();
      this.#expectPunctuation(")");
      return { kind: "call", name: "INSTR", arguments: [haystack, needle] };
    }
    if (upper === "SUBSTRING" && this.#peek().text === "(") {
      // E021-06. Both the standard SUBSTRING(s FROM a FOR b) and the comma spelling parse into
      // one SUBSTR call; the comma form falls through to the ordinary call path below.
      const restore = this.#index;
      this.#expectPunctuation("(");
      // SUBSTRING() names no overload (PostgreSQL's 42883), not a malformed expression.
      if (this.#symbolAhead(")")) {
        if (this.parsingTypeModifiers) return this.#modifierFunctionArguments();
        throw new TypeError("SUBSTRING requires a string argument");
      }
      const operand = this.#expression();
      if (this.#isKeyword("FROM")) {
        this.#keyword("FROM");
        const args = [operand, this.#expression()];
        if (this.#isKeyword("FOR")) {
          this.#keyword("FOR");
          args.push(this.#expression());
        }
        this.#expectPunctuation(")");
        // PostgreSQL reads a string constant after FROM as a POSIX pattern: the first match.
        const pattern = args[1];
        if (args.length === 2 && pattern?.kind === "literal" && typeof pattern.value === "string") {
          return { kind: "call", name: "REGEXP_SUBSTR", arguments: args };
        }
        return { kind: "call", name: "SUBSTR", arguments: args };
      }
      this.#index = restore;
    }
    if (upper === "OVERLAY" && this.#peek().text === "(") {
      // OVERLAY(s PLACING r FROM start [FOR length]).
      this.#expectPunctuation("(");
      if (this.parsingTypeModifiers && this.#peek().text === ")")
        return this.#modifierFunctionArguments();
      const start = this.#index;
      const args = [this.#expression()];
      if (this.parsingTypeModifiers && !this.#isKeyword("PLACING")) {
        this.#index = start;
        return this.#modifierFunctionArguments();
      }
      this.#keyword("PLACING");
      args.push(this.#expression());
      this.#keyword("FROM");
      args.push(this.#expression());
      if (this.#isKeyword("FOR")) {
        this.#keyword("FOR");
        args.push(this.#expression());
      }
      this.#expectPunctuation(")");
      return { kind: "call", name: "OVERLAY", arguments: args };
    }
    if (upper === "TRIM" && this.#peek().text === "(") {
      // E021-09 and T056: TRIM([LEADING|TRAILING|BOTH] [characters] FROM source), and PostgreSQL's
      // TRIM([side] source [, characters]). A plain TRIM falls through to the ordinary call path.
      const restore = this.#index;
      this.#expectPunctuation("(");
      const side = (["LEADING", "TRAILING", "BOTH"] as const).find((word) => this.#isKeyword(word));
      if (side !== undefined) this.#keyword(side);
      const name = side === "LEADING" ? "LTRIM" : side === "TRAILING" ? "RTRIM" : "TRIM";
      const first = this.#isKeyword("FROM") ? undefined : this.#expression();
      if (this.#isKeyword("FROM")) {
        this.#keyword("FROM");
        const source = this.#expression();
        this.#expectPunctuation(")");
        return {
          kind: "call",
          name,
          arguments: first === undefined ? [source] : [source, first],
        };
      }
      if (side !== undefined && first !== undefined) {
        const args = [first];
        if (this.#punctuation(",")) args.push(this.#expression());
        this.#expectPunctuation(")");
        return { kind: "call", name, arguments: args };
      }
      this.#index = restore;
    }
    if (upper === "CAST" && this.#peek().text === "(") {
      this.#expectPunctuation("(");
      const operand = this.#expression();
      this.#keyword("AS");
      const cast = this.#castTo(operand);
      this.#expectPunctuation(")");
      return cast;
    }
    if (this.parsingTypeModifiers && this.#peek().kind === "string") {
      // Type-name constants are expression syntax; their input functions do not run here.
      this.#index++;
      return { kind: "literal", value: null };
    }
    if (upper === "DATE" && this.#peek().kind === "string") {
      const text = this.#take("string").text;
      return {
        kind: "literal",
        value:
          this.legacy !== undefined
            ? this.legacy.dateDomainValue(text)
            : tagDomainLiteral("date", text),
        internalSqlValue: true,
        sqlDomain: { kind: "date" },
      };
    }
    if ((upper === "TIMESTAMP" || upper === "DATETIME") && this.#peek().kind === "string") {
      const text = this.#take("string").text;
      let value: Date;
      try {
        value =
          this.legacy !== undefined
            ? this.legacy.timestampLiteral(text)
            : nativeTimestampLiteral(text);
      } catch (error) {
        if (!recordDeclaredTypes) throw error;
        // The cast reads every spelling the type's input does, and reports the others.
        return {
          kind: "call",
          name: "CAST",
          arguments: [
            { kind: "literal", value: text },
            { kind: "literal", value: "datetime", timestamp: true },
          ],
        };
      }
      if (recordDeclaredTypes) timestampLiteralSources.set(value, text.trim());
      return { kind: "literal", value, timestamp: true };
    }
    if (upper === "TIME" && this.#peek().kind === "string") {
      const text = this.#take("string").text;
      return {
        kind: "literal",
        value:
          this.legacy !== undefined
            ? this.legacy.timeDomainValue(text)
            : tagDomainLiteral("time", text),
        internalSqlValue: true,
        sqlDomain: { kind: "time" },
      };
    }
    if (upper === "INTERVAL" && this.#peek().kind === "string") {
      const text = this.#take("string").text;
      return {
        kind: "literal",
        value:
          this.legacy !== undefined
            ? this.legacy.intervalDomainValue(text)
            : tagDomainLiteral("interval", text),
        internalSqlValue: true,
        sqlDomain: { kind: "interval" },
      };
    }
    if (upper === "ARRAY" && this.#punctuation("[")) {
      const arguments_: Expression[] = [];
      if (!this.#punctuation("]")) {
        arguments_.push(...this.#expressionList());
        this.#expectPunctuation("]");
      }
      return { kind: "call", name: "ARRAY", arguments: arguments_ };
    }
    if (recordDeclaredTypes && upper === "ARRAY" && this.#punctuation("(")) {
      if (!this.#queryAhead()) throw new TypeError("ARRAY takes a list in brackets or a subquery");
      return arraySubquery(this.#subqueryBody(), this.nextDerivedSequence());
    }
    if (this.#punctuation("(")) {
      if (this.parsingTypeModifiers) return this.#modifierFunctionArguments();
      if (
        upper === "ROW_NUMBER" ||
        upper === "RANK" ||
        upper === "DENSE_RANK" ||
        upper === "PERCENT_RANK" ||
        upper === "CUME_DIST"
      ) {
        if (this.#peek().text !== ")") {
          // PostgreSQL: rank(x) … is the ordered-set aggregate (42809 without WITHIN GROUP),
          // row_number(x) has no such overload (42883).
          throw new TypeError(
            upper === "ROW_NUMBER"
              ? "ROW_NUMBER takes no arguments"
              : `WITHIN GROUP is required for ordered-set aggregate ${upper.toLowerCase()}`,
          );
        }
        this.#expectPunctuation(")");
        if (recordDeclaredTypes && !this.#isKeyword("OVER") && !this.#isKeyword("FILTER"))
          throw new TypeError(`window function ${upper.toLowerCase()} requires an OVER clause`);
        this.#keyword("OVER");
        const { partitionBy, orderBy, frame } = this.#overClause();
        if (frame !== undefined && !recordDeclaredTypes) {
          throw new TypeError(`${upper} does not take a window frame`);
        }
        return {
          kind: "window",
          name: upper,
          partitionBy,
          orderBy,
          ...(frame === undefined ? {} : { frame }),
        };
      }
      if (upper === "NTILE") {
        const bucketExpression = this.#expression();
        this.#expectPunctuation(")");
        if (recordDeclaredTypes && bucketExpression.kind !== "literal")
          throw new TypeError("NTILE supports only a constant bucket count");
        if (
          bucketExpression.kind !== "literal" ||
          typeof bucketExpression.value !== "number" ||
          !Number.isInteger(bucketExpression.value) ||
          bucketExpression.value < 1
        ) {
          throw new TypeError("NTILE requires a positive integer bucket count");
        }
        this.#keyword("OVER");
        const { partitionBy, orderBy, frame } = this.#overClause();
        if (frame !== undefined && !recordDeclaredTypes)
          throw new TypeError("NTILE does not take a window frame");
        if (orderBy.length === 0) {
          throw new TypeError("NTILE requires ORDER BY inside OVER (...)");
        }
        return {
          kind: "window",
          name: "NTILE",
          partitionBy,
          orderBy,
          offset: bucketExpression.value,
          ...(frame === undefined ? {} : { frame }),
        };
      }
      if (upper === "FIRST_VALUE" || upper === "LAST_VALUE" || upper === "NTH_VALUE") {
        const argument = this.#expression();
        // T618: NTH_VALUE takes the position as a second, constant argument.
        let position = 1;
        if (upper === "NTH_VALUE") {
          this.#expectPunctuation(",");
          const nth = this.#expression();
          if (recordDeclaredTypes && nth.kind !== "literal")
            throw new TypeError("NTH_VALUE supports only a constant position");
          if (
            nth.kind !== "literal" ||
            typeof nth.value !== "number" ||
            !Number.isInteger(nth.value) ||
            nth.value < 1
          ) {
            throw new TypeError("NTH_VALUE requires a positive integer position");
          }
          position = nth.value;
        }
        this.#expectPunctuation(")");
        if (argument.kind === "wildcard") {
          throw new TypeError(`${upper} requires a value argument`);
        }
        requireTypedArgument(upper, argument);
        this.#keyword("OVER");
        const { partitionBy, orderBy, frame } = this.#overClause();
        if (orderBy.length === 0) {
          throw new TypeError(`${upper} requires ORDER BY inside OVER (...)`);
        }
        return {
          kind: "window",
          name: upper,
          partitionBy,
          orderBy,
          argument,
          ...(upper === "NTH_VALUE" ? { offset: position } : {}),
          ...(frame === undefined ? {} : { frame }),
        };
      }
      if (upper === "LAG" || upper === "LEAD") {
        const lagArgs: Expression[] = [];
        if (!this.#punctuation(")")) {
          lagArgs.push(...this.#expressionList());
          this.#expectPunctuation(")");
        }
        if (lagArgs.length < 1 || lagArgs.length > 3) {
          throw new TypeError(
            `${upper} takes a value, an optional offset, and an optional default`,
          );
        }
        // (A default gives the value its type, or both are text.)
        if (lagArgs.length < 3) requireTypedArgument(upper, lagArgs[0]);
        if (recordDeclaredTypes) {
          const typed = typedWindowShift(upper, lagArgs);
          if (typed !== undefined) {
            this.#keyword("OVER");
            return Object.assign(typed, this.#overClause());
          }
        }
        const constant = (expression: Expression, label: string): QueryValue => {
          if (
            hasAggregate(expression) ||
            expressionColumns(expression).length > 0 ||
            containsParameter(expression)
          ) {
            throw new TypeError(`${upper} ${label} must be a constant`);
          }
          if (this.legacy === undefined) {
            throw new TypeError(`${upper} ${label} must be a constant`);
          }
          return asQueryValue(this.legacy.evaluate(expression));
        };
        const offsetExpression = lagArgs[1];
        let offset = 1;
        if (offsetExpression !== undefined) {
          const value = constant(offsetExpression, "offset");
          if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
            throw new TypeError(`${upper} offset must be a non-negative integer`);
          }
          offset = value;
        }
        const fallbackExpression = lagArgs[2];
        const fallback: QueryValue =
          fallbackExpression === undefined ? null : constant(fallbackExpression, "default");
        this.#keyword("OVER");
        const { partitionBy, orderBy, frame } = this.#overClause();
        if (frame !== undefined) throw new TypeError(`${upper} does not take a window frame`);
        if (orderBy.length === 0) {
          throw new TypeError(`${upper} requires ORDER BY inside OVER (...)`);
        }
        const argument = lagArgs[0];
        if (argument === undefined || argument.kind === "wildcard") {
          throw new TypeError(`${upper} requires a value argument`);
        }
        return {
          kind: "window",
          name: upper,
          partitionBy,
          orderBy,
          argument,
          offset,
          ...(fallback === null ? {} : { fallback }),
        };
      }
      if (recordDeclaredTypes && upper === "ROW") {
        const fields = this.#punctuation(")") ? [] : this.#expressionList();
        if (fields.length > 0) this.#expectPunctuation(")");
        const row: Expression = {
          kind: "call",
          name: "JSON_OBJECT",
          arguments: fields.flatMap((field, i) => [
            { kind: "literal", value: `f${String(i + 1)}` },
            field,
          ]),
        };
        rememberJsonCall(row, "ROW_VALUE");
        return row;
      }
      if (
        upper === "JSON_OBJECT" ||
        upper === "JSON_BUILD_OBJECT" ||
        upper === "JSONB_BUILD_OBJECT"
      ) {
        return this.#jsonObject(upper);
      }
      if (upper === "DATE") {
        // PostgreSQL's date(x) is the DATE cast spelled as a function.
        const operand = this.#expression();
        this.#expectPunctuation(")");
        return {
          kind: "call",
          name: "CAST",
          arguments: [operand, { kind: "literal", value: "date" }],
        };
      }
      if (upper === "PERCENTILE_CONT" || upper === "PERCENTILE_DISC" || upper === "MODE") {
        return this.#orderedSetAggregate(upper);
      }
      const statistical = statisticalAggregates.get(upper);
      if (statistical !== undefined && !recordDeclaredTypes)
        return this.#statisticalAggregate(statistical);
      if (
        !recordDeclaredTypes &&
        (upper === "EVERY" || upper === "BOOL_AND" || upper === "BOOL_OR")
      ) {
        return this.#booleanAggregate(upper);
      }
      // SUBSTRING/CEILING/CHAR_LENGTH are standard spellings; SUBSTR/CEIL/LENGTH are the
      // canonical plan names. ANY_VALUE picks an implementation-dependent row of the group
      // (T626); MIN is one such choice and reuses its accumulator exactly. EVERY is SQL's
      // synonym for BOOL_AND; next/ lowers BOOL_AND/BOOL_OR directly to its BoolAccumulator.
      const nativeJsonAggregate =
        recordDeclaredTypes &&
        /^JSONB?_(?:AGG(?:_STRICT)?|OBJECT_AGG(?:_UNIQUE)?(?:_STRICT)?)$/u.test(upper);
      const jsonObjectAggregate = nativeJsonAggregate && upper.includes("OBJECT_AGG");
      const name = (
        nativeJsonAggregate
          ? "JSON_ARRAYAGG"
          : upper === "ANY_VALUE"
            ? "MIN"
            : upper === "EVERY"
              ? "BOOL_AND"
              : (statistical ?? functionSpellings.get(upper) ?? upper)
      ) as AggregateName | ScalarFunctionName;
      if (
        name === "MINNOW_TUPLE_KEY" ||
        name === "MINNOW_COLLATE" ||
        name === OPERATOR_CHAIN ||
        name === "MINNOW_ARRAY_AT" ||
        name === "MINNOW_ARRAY_FROM_JSON" ||
        name === "MINNOW_ARRAY_ELEMENT" ||
        name === "MINNOW_SINGLE_VALUE" ||
        name === "MINNOW_JSON_GET" ||
        name === "MINNOW_JSON_GET_TEXT" ||
        name === "MINNOW_REGEX_MATCH" ||
        name === "MINNOW_LIKE_ESCAPE" ||
        name === "MINNOW_TIMESTAMP_TEXT" ||
        name === "MINNOW_TO_CHAR_LOCAL"
      ) {
        throw new TypeError(`Unsupported function: ${identifier}`);
      }
      if (
        !aggregateNames.has(name as AggregateName) &&
        !scalarFunctionNames.has(name) &&
        !(recordDeclaredTypes && nextFunctions.has(name))
      )
        throw new TypeError(`Unsupported function: ${identifier}`);
      if (name === "NEXTVAL" || name === "CURRVAL")
        this.usesSequenceCalls = this.#volatileCte = true;
      if (volatileScalarFunctionNames.has(name))
        this.usesVolatileFunctions = this.#volatileCte = true;
      let distinct = false;
      if (this.#isKeyword("DISTINCT")) {
        if (!aggregateNames.has(name as AggregateName)) {
          throw new TypeError("DISTINCT is only supported inside aggregate functions");
        }
        this.#keyword("DISTINCT");
        distinct = true;
      } else if (this.#isKeyword("ALL") && aggregateNames.has(name as AggregateName)) {
        // E091-06: ALL is the default set quantifier, so it only has to parse.
        this.#keyword("ALL");
      }
      const args: Expression[] = [];
      let aggregateOrderBy: CompiledQuery["orderBy"] | undefined;
      if (!this.#punctuation(")")) {
        if (name === "STRING_AGG") {
          args.push(...this.#expressionList());
          if (args.length !== 2) throw new TypeError("STRING_AGG requires a value and delimiter");
          if (this.#isKeyword("ORDER")) aggregateOrderBy = this.#orderByClause();
        } else if (name === "JSON_ARRAYAGG") {
          args.push(this.#expression());
          if (jsonObjectAggregate) {
            this.#expectPunctuation(",");
            args.push(this.#expression());
          }
          if (this.#isKeyword("ORDER")) aggregateOrderBy = this.#orderByClause();
        } else {
          args.push(...this.#expressionList());
          if (recordDeclaredTypes && this.#isKeyword("ORDER") && args[0]?.kind !== "wildcard")
            aggregateOrderBy = this.#ordinaryAggregateOrder(upper, name);
        }
        this.#expectPunctuation(")");
      }
      const distinctArity = name === "STRING_AGG" || jsonObjectAggregate ? 2 : 1;
      if (distinct && (args.length !== distinctArity || args[0]?.kind === "wildcard")) {
        throw new TypeError(`${name}(DISTINCT) requires exactly one scalar argument`);
      }
      if (name === "STRING_AGG" && args.length === 0) {
        throw new TypeError("STRING_AGG requires a value and delimiter");
      }
      if (
        aggregateNames.has(name as AggregateName) &&
        name !== "STRING_AGG" &&
        args.length !== (jsonObjectAggregate ? 2 : 1)
      )
        throw new TypeError(`${name} requires exactly one argument`);
      if (name === "JSON_ARRAYAGG" && args[0]?.kind === "wildcard") {
        throw new TypeError("JSON_ARRAYAGG requires a scalar value expression");
      }
      requireTypedArgument(upper, args[0]);
      const simple = simpleScalarFunctionMeta.get(name);
      if (simple !== undefined) {
        if (name === "AGE" && args.length === 1) {
          // AGE(x) is AGE(CURRENT_DATE, x): the statement clock, resolved once per statement.
          this.usesStatementDatetime = true;
          args.unshift({ kind: "call", name: "CURRENT_DATE", arguments: [] });
        }
        if (
          !(recordDeclaredTypes && upper === "ROW_TO_JSON") &&
          (args.length < simple.minArgs || args.length > simple.maxArgs)
        ) {
          const range =
            simple.minArgs === simple.maxArgs
              ? `exactly ${String(simple.minArgs)}`
              : simple.maxArgs === Number.POSITIVE_INFINITY
                ? `at least ${String(simple.minArgs)}`
                : `${String(simple.minArgs)} to ${String(simple.maxArgs)}`;
          throw new TypeError(`${name} takes ${range} argument${simple.maxArgs === 1 ? "" : "s"}`);
        }
        if (args.some((argument) => argument.kind === "wildcard")) {
          throw new TypeError(`${name} takes scalar arguments`);
        }
      }
      if (name === "ROUND" && (args.length < 1 || args.length > 2))
        throw new TypeError("ROUND requires one or two arguments");
      if (name === "COALESCE" && args.length < 1)
        throw new TypeError("COALESCE requires at least one argument");
      if (
        (name === "UPPER" ||
          name === "LOWER" ||
          name === "LENGTH" ||
          name === "OCTET_LENGTH" ||
          name === "ABS" ||
          name === "FLOOR" ||
          name === "CEIL" ||
          name === "SQRT") &&
        args.length !== 1
      ) {
        throw new TypeError(`${name} requires exactly one argument`);
      }
      if (
        (name === "TRIM" || name === "LTRIM" || name === "RTRIM") &&
        (args.length < 1 || args.length > 2)
      ) {
        throw new TypeError(`${name} takes a string and optional trim characters`);
      }
      if ((name === "LPAD" || name === "RPAD") && (args.length < 2 || args.length > 3)) {
        throw new TypeError(`${name} requires a string, a length, and an optional fill`);
      }
      if (name === "OVERLAY" && (args.length < 3 || args.length > 4)) {
        throw new TypeError("OVERLAY requires a string, a replacement, a start, and a length");
      }
      if (statementDatetimeNames.has(name) && args.length !== 0) {
        throw new TypeError(`${name} takes no arguments`);
      }
      if (volatileScalarFunctionNames.has(name) && args.length !== 0) {
        throw new TypeError(`${name} takes no arguments`);
      }
      if (
        (name === "JSON_VALUE" || name === "JSON_QUERY" || name === "JSON_EXISTS") &&
        args.length !== 2
      ) {
        throw new TypeError(`${name} requires a JSON document and a path`);
      }
      if (name === "JSON_OBJECT" && args.length % 2 !== 0) {
        throw new TypeError("JSON_OBJECT takes key and value pairs");
      }
      if (name === "IS_JSON") {
        throw new TypeError("function is_json does not exist: write the predicate, x IS JSON");
      }
      // The path is fixed at compile time, so a malformed one fails here rather than per row.
      if (name === "JSON_VALUE" || name === "JSON_QUERY" || name === "JSON_EXISTS") {
        const path = args[1];
        if (
          this.legacy !== undefined &&
          !recordDeclaredTypes &&
          path?.kind === "literal" &&
          typeof path.value === "string"
        ) {
          this.legacy.parseJsonPath(path.value, name);
        }
      }
      if (
        (name === "NULLIF" || name === "MOD" || name === "POWER" || name === "INSTR") &&
        args.length !== 2
      ) {
        throw new TypeError(`${name} requires exactly two arguments`);
      }
      if ((name === "GREATEST" || name === "LEAST") && args.length < 1) {
        throw new TypeError(`${name} requires at least one argument`);
      }
      if (name === "REPLACE" && args.length !== 3) {
        throw new TypeError("REPLACE requires a string, a search, and a replacement");
      }
      if (name === "SUBSTR" && (args.length < 2 || args.length > 3))
        throw new TypeError("SUBSTR requires a string, a start, and an optional length");
      // substring(text, 'pattern') is PostgreSQL's regular-expression form, like its FROM
      // spelling above; substr(text, 'pattern') is a start position that fails to read.
      const substringPattern = args[1];
      if (
        upper === "SUBSTRING" &&
        args.length === 2 &&
        substringPattern?.kind === "literal" &&
        typeof substringPattern.value === "string"
      ) {
        return { kind: "call", name: "REGEXP_SUBSTR", arguments: args };
      }
      if (name === "DATE_TRUNC") {
        if (args.length !== 2)
          throw new TypeError("DATE_TRUNC requires a unit and a datetime argument");
        const unit = args[0];
        if (
          unit?.kind === "literal" &&
          typeof unit.value === "string" &&
          !dateTruncUnits.has(unit.value.toLowerCase())
        ) {
          throw new TypeError(`Unsupported DATE_TRUNC unit: ${unit.value}`);
        }
      }
      if (aggregateNames.has(name as AggregateName) && this.#isKeyword("FILTER")) {
        if (name === "JSON_ARRAYAGG" && !recordDeclaredTypes) {
          throw new TypeError("JSON_ARRAYAGG FILTER is not supported; filter rows in WHERE");
        }
        // FILTER (WHERE cond) desugars into the aggregate's argument: rows failing the filter
        // contribute NULL, which every aggregate skips — COUNT(*) counts a CASE over 1.
        this.#keyword("FILTER");
        this.#expectPunctuation("(");
        this.#keyword("WHERE");
        const condition = this.#expression();
        this.#expectPunctuation(")");
        if (hasAggregate(condition)) {
          throw new TypeError("aggregate functions are not allowed in FILTER");
        }
        if (recordDeclaredTypes && containsWindow(condition))
          throw new TypeError("window functions are not allowed in FILTER");
        const counted = (expression: Expression): Expression => ({
          kind: "case",
          branches: [{ when: condition, then: expression }],
        });
        const argument = args[0];
        const kept: Expression =
          argument === undefined || argument.kind === "wildcard"
            ? { kind: "literal", value: 1 }
            : argument;
        if (name === "JSON_ARRAYAGG" || (name === "STRING_AGG" && recordDeclaredTypes))
          args.push(condition);
        else {
          args.splice(0, args.length, counted(kept));
          // A dropped row's key is never computed; DISTINCT orders by the argument itself.
          for (const order of aggregateOrderBy ?? [])
            if (distinct || !["column", "literal", "parameter"].includes(order.expression.kind))
              order.expression = counted(order.expression);
        }
      }
      if (aggregateNames.has(name as AggregateName) && this.#isKeyword("OVER")) {
        if (name === "JSON_ARRAYAGG") {
          throw new TypeError("JSON_ARRAYAGG window use is not supported");
        }
        if (name === "STRING_AGG") {
          throw new TypeError("STRING_AGG window use is not supported");
        }
        if (distinct) throw new TypeError("DISTINCT window aggregates are not supported");
        if (aggregateOrderBy !== undefined)
          throw new TypeError("aggregate ORDER BY is not supported for window functions");
        this.#keyword("OVER");
        const { partitionBy, orderBy, frame } = this.#overClause();
        const argument = args[0];
        // An aggregate inside a window argument — SUM(SUM(total)) OVER (PARTITION BY region) —
        // is the running total of a grouped result, and legal wherever the block is grouped.
        // The parser cannot see the GROUP BY yet, so the block assembler decides.
        return {
          kind: "window",
          name: name as AggregateName,
          partitionBy,
          orderBy,
          ...(argument === undefined || argument.kind === "wildcard" ? {} : { argument }),
          ...(frame === undefined ? {} : { frame }),
        };
      }
      if (
        recordDeclaredTypes &&
        aggregateNames.has(name as AggregateName) &&
        [...args, ...(aggregateOrderBy ?? []).map(({ expression }) => expression)].some(
          containsWindow,
        )
      )
        throw misplacedWindow(
          [...args, ...(aggregateOrderBy ?? []).map(({ expression }) => expression)],
          new TypeError("aggregate function calls cannot contain window function calls"),
        );
      if (upper === "ARRAY_AGG" && args[0] !== undefined) {
        args[0] = { kind: "call", name: "MINNOW_ARRAY_ELEMENT", arguments: [args[0]] };
      }
      const call: Expression = {
        kind: "call",
        name,
        arguments: args,
        ...(distinct ? { distinct: true } : {}),
        ...(aggregateOrderBy === undefined ? {} : { aggregateOrderBy }),
      };
      if (
        recordDeclaredTypes &&
        (upper.startsWith("JSON") ||
          upper === "TO_JSON" ||
          upper === "TO_JSONB" ||
          upper === "ROW_TO_JSON")
      )
        rememberJsonCall(call, upper);
      if (recordDeclaredTypes && upper === "DATE_PART") rememberDatePart(call);
      return upper === "ARRAY_AGG"
        ? { kind: "call", name: "MINNOW_ARRAY_FROM_JSON", arguments: [call] }
        : call;
    }
    let reference = identifier;
    const parts = [identifier],
      quoted = [false];
    if (this.#punctuation(".")) {
      // E051-07: `alias.*` selects one source's columns.
      if (this.#peek().kind === "operator" && this.#peek().text === "*") {
        this.#index += 1;
        return { kind: "wildcard", table: identifier };
      }
      quoted.push(this.#peek().quoted === true);
      const name = this.#identifier();
      parts.push(name);
      reference += `.${name}`;
    }
    const result: Expression = { kind: "column", reference };
    if (recordDeclaredTypes && quoted.some(Boolean))
      rememberIdentifierSource(result, parts, quoted);
    return result;
  }

  /** The parenthesized column set of a full-text expression: `(*)` or `(col[, col...])`. */
  #ftsColumns(): Expression[] | "*" {
    this.#expectPunctuation("(");
    if (this.#symbolAhead("*")) {
      this.#index += 1;
      this.#expectPunctuation(")");
      return "*";
    }
    const columns: Expression[] = [];
    for (;;) {
      let reference = this.#identifier();
      if (this.#punctuation(".")) reference += `.${this.#identifier()}`;
      columns.push({ kind: "column", reference });
      if (!this.#punctuation(",")) break;
    }
    this.#expectPunctuation(")");
    return columns;
  }

  /** ORDER BY after the arguments of a function that is not STRING_AGG or a collecting one. */
  #ordinaryAggregateOrder(written: string, name: string): CompiledQuery["orderBy"] | undefined {
    if (!aggregateNames.has(name as AggregateName)) {
      // These are grammar, where PostgreSQL takes no ORDER BY.
      if (["COALESCE", "NULLIF", "GREATEST", "LEAST"].includes(name)) return undefined;
      throw new TypeError(
        `ORDER BY specified, but ${written.toLowerCase()} is not an aggregate function`,
      );
    }
    // It is lowered as MIN, which cannot say which value comes first.
    if (written === "ANY_VALUE") throw new TypeError("ANY_VALUE ORDER BY is not supported");
    return this.#orderByClause();
  }

  /**
   * PERCENTILE_CONT(f), PERCENTILE_DISC(f), and MODE(), each followed by
   * `WITHIN GROUP (ORDER BY x [ASC | DESC])`. The fraction is evaluated once per group.
   */
  #orderedSetAggregate(name: "PERCENTILE_CONT" | "PERCENTILE_DISC" | "MODE"): Expression {
    // The opening parenthesis is already consumed by the call dispatch.
    const direct: Expression[] = [];
    if (!this.#punctuation(")")) {
      direct.push(...this.#expressionList());
      this.#expectPunctuation(")");
    }
    if (name === "MODE" ? direct.length !== 0 : direct.length !== 1) {
      throw new TypeError(
        name === "MODE" ? "MODE() takes no arguments" : `${name} takes one fraction argument`,
      );
    }
    if (direct.some((argument) => argument.kind === "wildcard" || hasAggregate(argument))) {
      throw new TypeError(`${name} takes a constant fraction`);
    }
    if (!this.#isKeyword("WITHIN")) {
      throw new TypeError(`${name} requires WITHIN GROUP (ORDER BY ...)`);
    }
    this.#keyword("WITHIN");
    this.#keyword("GROUP");
    this.#expectPunctuation("(");
    if (!this.#isKeyword("ORDER")) {
      throw new TypeError(`${name} requires WITHIN GROUP (ORDER BY ...)`);
    }
    const order = this.#orderByClause();
    this.#expectPunctuation(")");
    const sorted = order[0];
    if (sorted === undefined || order.length !== 1) {
      throw new TypeError(`${name} takes exactly one ORDER BY expression`);
    }
    if (hasAggregate(sorted.expression) || containsWindow(sorted.expression)) {
      throw new TypeError(`${name} cannot order by another aggregate`);
    }
    requireTypedArgument(name, sorted.expression);
    if (recordDeclaredTypes && this.#isKeyword("FILTER")) {
      this.#keyword("FILTER");
      this.#expectPunctuation("(");
      this.#keyword("WHERE");
      const condition = this.#expression();
      this.#expectPunctuation(")");
      if (hasAggregate(condition))
        throw new TypeError("aggregate functions are not allowed in FILTER");
      if (containsWindow(condition))
        throw new TypeError("window functions are not allowed in FILTER");
      // These aggregates skip NULLs, so a row the filter drops contributes one.
      sorted.expression = {
        kind: "case",
        branches: [{ when: condition, then: sorted.expression }],
      };
    }
    if (recordDeclaredTypes && this.#isKeyword("OVER")) {
      // PostgreSQL refuses it once its own parts have types, before it reads the window. A
      // window has no field for the fraction, which takes the place of the keys.
      this.#keyword("OVER");
      if (this.#peek().kind === "identifier") this.#index += 1;
      else this.#overClause();
      return {
        kind: "window",
        name,
        partitionBy: direct,
        orderBy: [],
        argument: sorted.expression,
      };
    }
    if (this.#isKeyword("FILTER") || this.#isKeyword("OVER")) {
      throw new TypeError(`${name} does not support FILTER or OVER`);
    }
    return {
      kind: "call",
      name,
      arguments: [copyLoweredStructured(sorted.expression), ...direct],
      aggregateOrderBy: [sorted],
    };
  }

  /** Keyword expressions have grammar of their own, even when they look like function calls. */
  #modifierKeywordExpression(upper: string): Expression | undefined {
    const next = this.#peek();
    const call = next.kind === "punctuation" && next.text === "(";
    if (upper === "CAST" && !call) throw new TypeError("Expected CAST expression");
    if (modifierTypeOrFunction.has(upper) && next.kind !== "string" && !call)
      throw new TypeError("Expected call or typed string");
    if (
      next.kind === "punctuation" &&
      next.text === "." &&
      (nonTextModifierKeyword.test(upper) || upper === "CASE")
    )
      throw new TypeError("Expected expression");
    if (upper === "ARRAY" || upper === "UNIQUE") {
      if (upper === "ARRAY" && next.kind === "punctuation" && next.text === "[") return undefined;
      this.#expectPunctuation("(");
      this.#queryExpression("(subquery)");
      this.#expectPunctuation(")");
      if (upper === "UNIQUE")
        throw new SqlTypeModifierError(
          "UNIQUE predicate is not yet implemented",
          next.start,
          1,
          "0A000",
        );
      return { kind: "literal", value: null };
    }
    if (call && ["COALESCE", "GREATEST", "LEAST", "NULLIF"].includes(upper)) {
      this.#expectPunctuation("(");
      if (upper === "NULLIF") {
        this.#expression();
        this.#expectPunctuation(",");
        this.#expression();
      } else this.#expressionList();
      this.#expectPunctuation(")");
      return { kind: "literal", value: null };
    }
    return undefined;
  }

  /** Parse an ordinary call without looking up its signature or evaluating its arguments. */
  #modifierFunctionArguments(): Expression {
    if (!this.#punctuation(")")) {
      const token = this.#peek();
      if (token.kind === "operator" && token.text === "*") this.#index++;
      else {
        if (this.#isKeyword("DISTINCT") || this.#isKeyword("ALL")) this.#index++;
        this.#expressionList();
        if (this.#isKeyword("ORDER")) this.#orderByClause();
      }
      this.#expectPunctuation(")");
    }
    if (this.#peek().kind === "string") this.#index++; // type-name constant
    if (this.#isKeyword("WITHIN")) {
      this.#keyword("WITHIN");
      this.#keyword("GROUP");
      this.#expectPunctuation("(");
      if (!this.#isKeyword("ORDER")) throw new TypeError("Expected ORDER BY");
      this.#orderByClause();
      this.#expectPunctuation(")");
    }
    if (this.#isKeyword("FILTER")) {
      this.#keyword("FILTER");
      this.#expectPunctuation("(");
      this.#keyword("WHERE");
      this.#expression();
      this.#expectPunctuation(")");
    }
    if (this.#isKeyword("OVER")) {
      this.#keyword("OVER");
      if (this.#peek().kind === "identifier") this.#identifier();
      else this.#overClause();
    }
    return { kind: "literal", value: null };
  }

  /**
   * VAR_POP/VAR_SAMP/STDDEV_POP/STDDEV_SAMP, for 0.x, built from the aggregates the executors already
   * have: the variance is E(x²) − E(x)², so one pass over SUM(x), SUM(x·x) and COUNT(x) gives
   * every form. Both executors and the vectorized group state stay untouched, and the NULL
   * rules fall out — COUNT skips NULLs, and a sample variance of one row divides by zero,
   * which this engine reads as NULL.
   */
  #statisticalAggregate(name: AggregateName): Expression {
    // The opening parenthesis is already consumed by the call dispatch.
    const argument = this.#expression();
    this.#expectPunctuation(")");
    if (hasAggregate(argument)) {
      throw new TypeError(`${name} cannot take another aggregate as its argument`);
    }
    const aggregate = (fn: AggregateName, operand: Expression): Expression => ({
      kind: "call",
      name: fn,
      arguments: [copyLowered(operand)],
    });
    const sampleForm = name !== "VAR_POP" && name !== "STDDEV_POP";
    const squares = aggregate("SUM", {
      kind: "binary",
      operator: "*",
      left: copyLowered(argument),
      right: copyLowered(argument),
    });
    const total = aggregate("SUM", argument);
    // COUNT is an integer, and over an integer argument so are both sums: left integer-typed, the
    // two divisions below would truncate as integer `/` does. PostgreSQL computes these in
    // NUMERIC, so the count is read through a decimal-typed one, which leaves its value alone.
    const count: Expression = {
      kind: "binary",
      operator: "*",
      left: aggregate("COUNT", argument),
      right: { kind: "literal", value: 1, decimal: true },
    };
    // sum(x²) − sum(x)² / n
    const spread: Expression = {
      kind: "binary",
      operator: "-",
      left: squares,
      right: {
        kind: "binary",
        operator: "/",
        left: {
          kind: "binary",
          operator: "*",
          left: total,
          right: copyLowered(total),
        },
        right: copyLowered(count),
      },
    };
    const divisor: Expression = sampleForm
      ? {
          kind: "binary",
          operator: "-",
          left: copyLowered(count),
          right: { kind: "literal", value: 1 },
        }
      : copyLowered(count);
    const variance: Expression = { kind: "binary", operator: "/", left: spread, right: divisor };
    if (name.startsWith("VAR")) return variance;
    return { kind: "call", name: "SQRT", arguments: [variance] };
  }

  /**
   * EVERY/BOOL_AND and BOOL_OR over a boolean argument: map true -> 1, false -> 0, and leave
   * NULL as NULL (no ELSE branch), so MIN and MAX skip NULLs and return NULL for all-NULL or
   * empty groups, matching PostgreSQL's three-valued boolean aggregate semantics.
   */
  #booleanAggregate(name: string): Expression {
    const argument = this.#expression();
    this.#expectPunctuation(")");
    if (hasAggregate(argument)) {
      throw new TypeError(`${name} cannot take another aggregate as its argument`);
    }
    // Evaluate `argument` exactly once (preserving volatile arguments such as `random() > 0.5`),
    // enforce boolean typing via `argument AND true`, and cast to integer (`true -> 1`,
    // `false -> 0`, `NULL -> NULL`) so MIN/MAX skip NULLs and return NULL for all-NULL groups.
    const indicator: Expression = {
      kind: "call",
      name: "CAST",
      arguments: [
        {
          kind: "logical",
          operator: "and",
          left: argument,
          right: { kind: "literal", value: true },
        },
        { kind: "literal", value: "number-integer", declaredTypeName: "integer" },
      ],
    };
    return {
      kind: "condition",
      operator: "=",
      left: {
        kind: "call",
        name: name === "BOOL_OR" ? "MAX" : "MIN",
        arguments: [indicator],
      },
      right: { kind: "literal", value: 1 },
    };
  }

  /**
   * JSON_OBJECT (T811) in both spellings: the standard's `KEY 'k' VALUE v` (with KEY optional)
   * and the flat `'k', v` pair list. Both become one call whose arguments alternate key and
   * value, so the evaluator has a single shape to read.
   */
  #jsonObject(source: string): Expression {
    if (recordDeclaredTypes && source !== "JSON_OBJECT") {
      const args = this.#punctuation(")") ? [] : this.#expressionList();
      if (args.length > 0) this.#expectPunctuation(")");
      const call: Expression = { kind: "call", name: "JSON_OBJECT", arguments: args };
      rememberJsonCall(call, source);
      return call;
    }
    let nativeSource = source;
    const args: Expression[] = [];
    if (!this.#punctuation(")")) {
      for (;;) {
        if (this.#isKeyword("KEY")) this.#keyword("KEY");
        args.push(this.#expression());
        if (this.#isKeyword("VALUE")) {
          this.#keyword("VALUE");
          args.push(this.#expression());
        } else {
          if (recordDeclaredTypes && source === "JSON_OBJECT") nativeSource = "JSON_OBJECT_ARRAY";
          this.#expectPunctuation(",");
          args.push(this.#expression());
        }
        if (!this.#punctuation(",")) break;
      }
      this.#expectPunctuation(")");
    }
    const call: Expression = { kind: "call", name: "JSON_OBJECT", arguments: args };
    if (recordDeclaredTypes) rememberJsonCall(call, nativeSource);
    return call;
  }

  /**
   * The window a specification starts from: `(w ORDER BY x)` takes w's PARTITION BY and ORDER BY.
   * `start` is the specification's own place: a definition sees only the ones before it.
   */
  #baseWindow(start: number): (OverClause & { name: string }) | undefined {
    const token = this.#peek();
    if (
      token.kind !== "identifier" ||
      (token.quoted !== true && /^(?:PARTITION|ORDER|ROWS|RANGE|GROUPS)$/iu.test(token.text))
    )
      return undefined;
    const name = this.#identifier();
    const base = this.#namedWindows.get(name);
    const inDefinitions = [...this.#namedWindows.values()].some((w) => w.start === start);
    if (base === undefined || (inDefinitions && base.start >= start))
      throw new TypeError(`Unknown window name: ${name}`);
    return { name, ...this.#windowAt(base.start) };
  }

  /** The window specification written at a token, read again without moving on. */
  #windowAt(start: number): OverClause {
    const resume = this.#index;
    this.#index = start;
    try {
      return this.#overClause();
    } finally {
      this.#index = resume;
    }
  }

  #overClause(): OverClause {
    if (this.#peek().kind === "identifier") {
      // T620: OVER w re-enters the definition the WINDOW clause gave that name.
      const name = this.#identifier();
      const definition = this.#namedWindows.get(name);
      if (definition === undefined) throw new TypeError(`Unknown window name: ${name}`);
      return this.#windowAt(definition.start);
    }
    const start = this.#index;
    this.#expectPunctuation("(");
    const partitionBy: Expression[] = [];
    const base = this.#baseWindow(start);
    if (base !== undefined) partitionBy.push(...base.partitionBy);
    if (this.#isKeyword("PARTITION")) {
      if (base !== undefined)
        throw new TypeError(`cannot override PARTITION BY clause of window "${base.name}"`);
      this.#keyword("PARTITION");
      this.#keyword("BY");
      partitionBy.push(...this.#expressionList());
    }
    if (base !== undefined && base.orderBy.length > 0 && this.#isKeyword("ORDER"))
      throw new TypeError(`cannot override ORDER BY clause of window "${base.name}"`);
    if (base?.frame !== undefined)
      throw new TypeError(`cannot copy window "${base.name}" because it has a frame clause`);
    const orderBy =
      base !== undefined && base.orderBy.length > 0 ? base.orderBy : this.#orderByClause();
    let frame: WindowFrame | undefined;
    if (this.#isKeyword("ROWS") || this.#isKeyword("RANGE") || this.#isKeyword("GROUPS")) {
      const unit = this.#isKeyword("ROWS") ? "rows" : this.#isKeyword("RANGE") ? "range" : "groups";
      this.#keyword(unit.toUpperCase());
      let start: WindowFrameBound;
      let end: WindowFrameBound;
      if (this.#isKeyword("BETWEEN")) {
        this.#keyword("BETWEEN");
        start = this.#frameBound(unit, "starting");
        this.#keyword("AND");
        end = this.#frameBound(unit, "ending");
      } else {
        // The single-bound shorthand: the bound is the frame start, the end is the current row.
        start = this.#frameBound(unit, "starting");
        end = { kind: "current-row" };
      }
      // Bound kinds are ordered even for an empty input; equal kinds can form an empty frame.
      if (
        start.kind === "unbounded-following" ||
        end.kind === "unbounded-preceding" ||
        (start.kind === "current-row" && end.kind === "preceding") ||
        (start.kind === "following" && (end.kind === "preceding" || end.kind === "current-row"))
      )
        throw new TypeError("Window frame bounds are reversed");
      if (unit === "groups" && orderBy.length === 0) {
        throw new TypeError("GROUPS frames require ORDER BY inside OVER (...)");
      }
      if (
        unit === "range" &&
        (start.offset !== undefined || end.offset !== undefined) &&
        orderBy.length !== 1
      )
        throw new TypeError("Offset RANGE frames require exactly one ORDER BY expression");
      let exclude: WindowFrameExclusion | undefined;
      if (this.#isKeyword("EXCLUDE")) {
        this.#keyword("EXCLUDE");
        if (this.#isKeyword("CURRENT")) {
          this.#keyword("CURRENT");
          this.#keyword("ROW");
          exclude = "current-row";
        } else if (this.#isKeyword("GROUP")) {
          this.#keyword("GROUP");
          exclude = "group";
        } else if (this.#isKeyword("TIES")) {
          this.#keyword("TIES");
          exclude = "ties";
        } else {
          this.#keyword("NO");
          this.#keyword("OTHERS");
          exclude = "no-others";
        }
      }
      frame = {
        unit,
        start,
        end,
        ...(exclude === undefined || exclude === "no-others" ? {} : { exclude }),
      };
    }
    this.#expectPunctuation(")");
    return { partitionBy, orderBy, ...(frame === undefined ? {} : { frame }) };
  }

  #frameBound(unit: "rows" | "range" | "groups", which: "starting" | "ending"): WindowFrameBound {
    if (this.#isKeyword("UNBOUNDED")) {
      this.#keyword("UNBOUNDED");
      if (this.#isKeyword("PRECEDING")) {
        this.#keyword("PRECEDING");
        return { kind: "unbounded-preceding" };
      }
      this.#keyword("FOLLOWING");
      return { kind: "unbounded-following" };
    }
    if (this.#isKeyword("CURRENT")) {
      this.#keyword("CURRENT");
      this.#keyword("ROW");
      return { kind: "current-row" };
    }
    if (recordDeclaredTypes && !this.#plainFrameOffset()) {
      const expression = this.#additive();
      const kind = this.#isKeyword("PRECEDING") ? "preceding" : "following";
      this.#keyword(kind.toUpperCase());
      return rememberFrameOffset<WindowFrame["start"]>({ kind, offset: 0 }, { expression });
    }
    if (recordDeclaredTypes && (this.#peek().kind === "parameter" || this.#isKeyword("NULL"))) {
      let metadata;
      if (this.#peek().kind === "parameter")
        metadata = { parameter: this.#parameterExpression().index };
      else {
        this.#keyword("NULL");
        metadata = { nullOffset: true as const };
      }
      const kind = this.#isKeyword("PRECEDING") ? "preceding" : "following";
      this.#keyword(kind.toUpperCase());
      return rememberFrameOffset<WindowFrame["start"]>({ kind, offset: 0 }, metadata);
    }
    // PostgreSQL's frame offset errors (22004, 22013). A negative RANGE offset is raised here,
    // where PostgreSQL raises it when the first row compares (so not over no rows).
    if (this.#isKeyword("NULL")) {
      if (which === "starting") throw new TypeError("frame starting offset must not be null");
      throw new TypeError("frame ending offset must not be null");
    }
    if (this.#isKeyword("INTERVAL") && unit === "rows")
      throw new TypeError("argument of ROWS must be type bigint, not type interval");
    if (this.#isKeyword("INTERVAL") && unit === "groups")
      throw new TypeError("argument of GROUPS must be type bigint, not type interval");
    if (this.#isKeyword("INTERVAL") || this.#peek().kind === "string")
      throw new TypeError("Window frame offsets other than numeric literals are not supported");
    // A sign is not a value: `-0` and `-0.0` are zero, which PostgreSQL accepts.
    let negated = false;
    if (
      this.#peek().kind === "operator" &&
      (this.#peek().text === "-" || this.#peek().text === "+")
    ) {
      negated = this.#peek().text === "-";
      this.#index += 1;
    }
    const literal = this.#take("number").text;
    // Sign and zero come from the literal's digits, never from Number(): `-1e-400` is negative
    // (PostgreSQL's NUMERIC keeps it exactly) though Number() makes it -0.
    const signed = negated ? "-" + literal : literal;
    const digits = frameOffsetDigits(literal);
    if (digits === null)
      throw new TypeError(
        "Window frame offsets must be non-negative integers, or numeric RANGE offsets",
      );
    const decimal = /[.eE]/u.test(literal);
    let offset: number;
    // The exact value when a double cannot hold it (past 2^53), so lowering never round-trips
    // it through Number().
    let exact: bigint | undefined;
    // PostgreSQL types a decimal literal, or an integer outside int8, as numeric.
    let numeric = decimal;
    if (unit === "range") {
      if (!recordDeclaredTypes && negated && !digits.zero) {
        if (which === "starting") throw new TypeError("frame starting offset must not be negative");
        throw new TypeError("frame ending offset must not be negative");
      }
      // RANGE keeps the value. One a double cannot hold (it would become 0 or Infinity) is
      // refused rather than changed.
      offset = digits.zero ? 0 : Number(signed);
      // Typed NUMERIC RANGE keeps the spelling until its key resolves the offset type.
      // Bound newly admitted exponents to PostgreSQL NUMERIC's representable scale/weight.
      const numericFits =
        digits.exponent >= -16383 && digits.digits.length + digits.exponent <= 131072;
      if (
        !digits.zero &&
        (offset === 0 || !Number.isFinite(offset)) &&
        (!recordDeclaredTypes || !numericFits)
      )
        throw new TypeError("RANGE frame offsets outside double precision are not supported");
      if (!decimal) {
        const value = BigInt(signed);
        if (value > 9007199254740991n || value < -9007199254740991n) exact = value;
        if (value > 9223372036854775807n || value < -9223372036854775808n) numeric = true;
      }
    } else {
      // ROWS and GROUPS take a bigint: PostgreSQL rounds a numeric literal half away from zero
      // (`-0.4` is 0, `-0.5` is -1, `-1e-400` is 0) before checking its sign and its range.
      // The range is signed, [-2^63, 2^63 - 1], and comes first: -9223372036854775808 is a
      // valid bigint, so it reaches the sign check (22013).
      const magnitude = roundedFrameOffset(digits);
      const rounded = negated ? -magnitude : magnitude;
      if (rounded > 9223372036854775807n || rounded < -9223372036854775808n)
        throw new TypeError("bigint out of range");
      if (!recordDeclaredTypes && rounded < 0n) {
        if (which === "starting") throw new TypeError("frame starting offset must not be negative");
        throw new TypeError("frame ending offset must not be negative");
      }
      offset = Number(rounded);
      if (rounded > 9007199254740991n || rounded < -9007199254740991n) exact = rounded;
    }
    const metadata =
      unit === "range" || numeric || exact !== undefined
        ? {
            ...(unit === "range" ? { text: signed } : {}),
            ...(numeric ? { numeric: true as const } : {}),
            ...(exact === undefined ? {} : { exact }),
          }
        : undefined;
    if (this.#isKeyword("PRECEDING")) {
      this.#keyword("PRECEDING");
      return rememberFrameOffset<WindowFrame["start"]>({ kind: "preceding", offset }, metadata);
    }
    this.#keyword("FOLLOWING");
    return rememberFrameOffset<WindowFrame["start"]>({ kind: "following", offset }, metadata);
  }

  /** Whether a frame offset is one number, parameter or NULL, which have their own handling. */
  #plainFrameOffset(): boolean {
    const first = this.#peek();
    const signed = first.kind === "operator" && (first.text === "-" || first.text === "+");
    const token = signed ? this.tokens[this.#index + 1] : first;
    if (
      token?.kind !== "number" &&
      (signed || (first.kind !== "parameter" && !this.#isKeyword("NULL")))
    )
      return false;
    const after = this.tokens[this.#index + (signed ? 2 : 1)];
    return after?.kind === "identifier" && /^(?:PRECEDING|FOLLOWING)$/iu.test(after.text);
  }

  /**
   * A pattern and its `ESCAPE`. A constant of one character (or none, where `shortest` is 0) stays a
   * property of the match; for any other operand the pattern is rewritten to escape with a
   * backslash, as PostgreSQL's like_escape does, and a NULL operand makes the match NULL.
   */
  #escapedPattern(shortest: 0 | 1): { right: Expression; escape?: string } {
    const right = this.#additive();
    if (!this.#isKeyword("ESCAPE")) return { right };
    this.#keyword("ESCAPE");
    const escape = this.#additive();
    if (escape.kind === "literal" && typeof escape.value === "string") {
      const { length } = Array.from(escape.value);
      if (length === 1 || length === shortest) return { right, escape: escape.value };
    }
    return {
      right: { kind: "call", name: "MINNOW_LIKE_ESCAPE", arguments: [right, escape] },
      escape: "\\",
    };
  }

  #comparison(): ComparisonOperator {
    const token = this.#take("operator");
    if (!["=", "!=", "<>", ">", ">=", "<", "<="].includes(token.text))
      throw new TypeError(`Expected comparison operator, found ${token.text}`);
    return token.text as ComparisonOperator;
  }

  #identifier(): string {
    const token = this.#take("identifier");
    return recordDeclaredTypes && token.quoted !== true ? token.text.toLowerCase() : token.text;
  }

  #isKeyword(value: string): boolean {
    const token = this.#peek();
    return (
      token.kind === "identifier" && token.quoted !== true && token.text.toUpperCase() === value
    );
  }

  /** IF [NOT] EXISTS, when it stands here. IF is not reserved: without the rest it is a name. */
  #ifClause(...words: readonly string[]): boolean {
    if (
      !this.#isKeyword("IF") ||
      this.tokens[this.#index + 1]?.kind !== "identifier" ||
      this.tokens[this.#index + 1]?.quoted === true
    )
      return false;
    this.#keyword("IF");
    for (const word of words) this.#keyword(word);
    return true;
  }

  #keyword(value: string): void {
    if (!this.#isKeyword(value))
      throw new TypeError(`Expected ${value}, found ${this.#peek().text || "end of query"}`);
    this.#index += 1;
  }

  #operator(value: string): void {
    const token = this.#take("operator");
    if (token.text !== value) throw new TypeError(`Expected ${value}, found ${token.text}`);
  }

  /** Whether the symbol comes next: a quoted name may spell one (`"*"`). */
  #symbolAhead(value: string, offset = 0): boolean {
    const token = this.tokens[this.#index + offset];
    return (token?.kind === "punctuation" || token?.kind === "operator") && token.text === value;
  }

  /** A FROM entry's name, and that name before a column's. */
  #entryName(name: string): string {
    return recordDeclaredTypes ? entryName(name) : name;
  }

  #punctuation(value: string): boolean {
    const token = this.#peek();
    if (token.kind !== "punctuation" || token.text !== value) return false;
    this.#index += 1;
    return true;
  }

  #expectPunctuation(value: string): void {
    if (!this.#punctuation(value)) throw new TypeError(`Expected ${value}`);
  }

  #take(kind: Token["kind"]): Token {
    const token = this.#peek();
    if (token.kind !== kind)
      throw new TypeError(`Expected ${kind}, found ${token.text || "end of query"}`);
    this.#index += 1;
    return token;
  }

  #peek(): Token {
    const last = this.tokens[this.tokens.length - 1];
    const end = last === undefined ? 0 : last.end;
    return this.tokens[this.#index] ?? { kind: "eof", text: "", start: end, end };
  }

  /**
   * Span of the token the parser is positioned on. Syntax errors throw while sitting on the token
   * that failed, so this is where the failure belongs; errors raised after a block finishes
   * parsing land on the token that follows it.
   */
  get span(): { start: number; end: number } {
    const { start, end } = this.#peek();
    return { start, end };
  }
}

// --- Shared select-block assembly ---------------------------------------------------------------
//
// The SQL parser and the typed query builder both end at these functions, so a builder query and
// its equivalent SQL produce byte-identical plans: the same validation errors, the same DISTINCT /
// COUNT(DISTINCT) / window desugars, and the same derived-source numbering (callers thread one
// sequence counter through every source they create, in parse order).

interface SelectBlockParts {
  sql: string;
  base: TableSource;
  joins: JoinPlan[];
  select: SelectItem[];
  distinct: boolean;
  predicates: Predicate[];
  /** Raw GROUP BY expressions; DISTINCT desugaring appends to a copy here. */
  groupBy: Expression[];
  having: Predicate[];
  orderBy: CompiledQuery["orderBy"];
  limit?: number;
  offset?: number;
  limitParameter?: number;
  offsetParameter?: number;
  limitWithTies?: boolean;
  /** GROUP BY GROUPING SETS/ROLLUP/CUBE: the grouping lists to union; groupBy is then unused. */
  groupingSets?: Expression[][];
  /** GROUP BY ordinals and aliases are already resolved (resolveGroupByReferences). */
  groupByResolved?: true;
  /** ORDER BY integer ordinals are already resolved (resolveOrderByOrdinals). */
  orderByOrdinalsResolved?: true;
}

/** Whether a subquery in `expression` reads a column of the enclosing query that `isKey` accepts. */
function subqueryReadsKey(
  expression: Expression,
  isKey: (column: Expression) => boolean,
  lookupCols: (tableName: string) => readonly string[] | undefined,
): boolean {
  const checkBlock = (
    sub: CompiledQuery,
    innerAliases: ReadonlySet<string>,
    innerCols: ReadonlySet<string>,
  ): boolean => {
    const subSources = [sub.base, ...sub.joins];
    const localAliases = new Set([...innerAliases, ...subSources.map((s) => s.alias)]);
    const localCols = new Set(innerCols);
    for (const s of subSources) {
      const cols = s.columnAliases ?? sourceWildcardColumns(s, lookupCols);
      if (cols !== undefined) {
        for (const c of cols) localCols.add(c);
      }
    }
    const subOutputAliases = new Set(sub.select.map((item) => item.alias));
    const checkExpr = (node: Expression, allowOutputAlias = false): boolean => {
      if (node.kind === "column") {
        if (allowOutputAlias && isResolvedOrderTarget(node)) return false;
        const colParts = columnExprParts(node);
        if (colParts?.qualifier !== undefined) {
          if (localAliases.has(colParts.qualifier)) return false;
        } else if (colParts !== undefined) {
          if (localCols.has(colParts.column)) return false;
          if (allowOutputAlias && subOutputAliases.has(colParts.column)) return false;
        }
        return isKey(node);
      }
      if (node.kind === "subquery" || node.kind === "exists") {
        return checkBlock(node.block, localAliases, localCols);
      }
      return childExpressions(node).some((child) => checkExpr(child, false));
    };
    for (const item of sub.select) if (checkExpr(item.expression)) return true;
    for (const p of sub.predicates) if (checkExpr(p.left) || checkExpr(p.right)) return true;
    for (const p of sub.having) if (checkExpr(p.left) || checkExpr(p.right)) return true;
    for (const g of sub.groupBy) if (checkExpr(g)) return true;
    for (const o of sub.orderBy) if (checkExpr(o.expression, true)) return true;
    for (const j of sub.joins) {
      if (checkExpr(j.left) || checkExpr(j.right) || (j.on !== undefined && checkExpr(j.on)))
        return true;
    }
    for (const s of subSources) {
      if (s.derived !== undefined && checkBlock(s.derived, innerAliases, innerCols)) return true;
      if (s.union?.blocks.some((m) => checkBlock(m, innerAliases, innerCols)) === true) return true;
      if (s.windowed !== undefined && checkBlock(s.windowed.block, innerAliases, innerCols))
        return true;
      if (
        s.recursive !== undefined &&
        (checkBlock(s.recursive.base, innerAliases, innerCols) ||
          checkBlock(s.recursive.step, innerAliases, innerCols))
      ) {
        return true;
      }
    }
    return false;
  };
  const visit = (node: Expression): boolean => {
    if (node.kind === "subquery" || node.kind === "exists") {
      return checkBlock(node.block, new Set(), new Set());
    }
    return childExpressions(node).some(visit);
  };
  return visit(expression);
}

/** Whether an expression of a grouped query reads a GROUP BY key itself, not through an aggregate. */
function readsGroupColumn(expression: Expression): boolean {
  if (isAggregateCall(expression) || isArrayAggregate(expression)) return false;
  if (expression.kind === "column") return true;
  return childExpressions(expression).some(readsGroupColumn);
}

const conditionReadsGroupColumns = ({ left, right }: Predicate): boolean =>
  readsGroupColumn(left) || readsGroupColumn(right);

/**
 * Whether a query with grouping sets needs all its groups in one place: a window and DISTINCT see
 * the groups of every set together, and HAVING, or an item that mixes an aggregate with a GROUP BY
 * key, reads a key that some sets leave out (NULL there).
 */
function readsAllGroups(parts: SelectBlockParts): boolean {
  if (parts.having.some(conditionReadsGroupColumns)) return true;
  if ((parts.groupingSets?.length ?? 0) < 2) return false;
  return (
    parts.distinct ||
    parts.orderBy.some((order) => containsWindow(order.expression)) ||
    parts.select.some(
      ({ expression }) =>
        containsWindow(expression) || (hasAggregate(expression) && readsGroupColumn(expression)),
    )
  );
}

/**
 * A query with grouping sets as a plain query over a derived table of its groups: one column for
 * each GROUP BY key, aggregate and GROUPING call it reads. HAVING becomes WHERE.
 */
function stageGroupingSets(
  parts: SelectBlockParts,
  sets: readonly Expression[][],
  normalize: (expression: Expression) => Expression,
  selectAliases: ReadonlySet<string>,
  nextSequence: () => number,
  columnsOf: ((tableName: string) => readonly string[] | undefined) | undefined,
  columnTypeOf: MergedJoinColumnTypeLookup | undefined,
): SelectBlockParts {
  const lookupCols = columnsOf ?? ((): undefined => undefined);
  const alias = mint("grouping sets", nextSequence());
  const outputs: SelectItem[] = [];
  const names = new Map<string, string>();
  const output = (expression: Expression): Expression => {
    const identity = encodeQueryIdentity(normalize(expression));
    let name = names.get(identity);
    if (name === undefined) {
      name = mint("group output", outputs.length);
      names.set(identity, name);
      outputs.push({ alias: name, expression });
    }
    const column: Expression = { kind: "column", reference: `${alias}.${name}` };
    rememberIdentifierSource(column, [alias, name], [true, true]);
    return column;
  };
  const keys = new Set(sets.flat().map((key) => encodeQueryIdentity(normalize(key))));
  const isLocalKey = (expression: Expression): boolean =>
    keys.has(encodeQueryIdentity(normalize(expression)));
  const overGroups = (expression: Expression): Expression => {
    if (
      isLocalKey(expression) ||
      isAggregateCall(expression) ||
      isArrayAggregate(expression) ||
      (expression.kind === "call" && expression.name === "GROUPING")
    )
      return output(expression);
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (subqueryReadsKey(expression, isLocalKey, lookupCols))
        throw new TypeError(
          "Correlated subqueries over rolled-up GROUPING SETS columns are not supported",
        );
      return expression;
    }
    if (expression.kind === "window") return mapWindowExpression(expression, overGroups);
    return mapChildExpressions(expression, overGroups);
  };
  const isOutputName = (expression: Expression): boolean =>
    expression.kind === "column" &&
    (isResolvedOrderTarget(expression) ||
      (columnExprParts(expression)?.qualifier === undefined &&
        selectAliases.has(columnExprParts(expression)?.column ?? "")));
  const select = parts.select.map((item) =>
    rowSelectItem(item, { expression: overGroups(item.expression) }),
  );
  const predicates = parts.having.map((predicate) => ({
    ...predicate,
    left: overGroups(predicate.left),
    right: overGroups(predicate.right),
  }));
  const orderBy = parts.orderBy.map((order) =>
    isOutputName(order.expression) ? order : { ...order, expression: overGroups(order.expression) },
  );
  const groups = lowerSelectBlock(
    {
      sql: "(groups)",
      base: parts.base,
      joins: parts.joins,
      select: outputs,
      distinct: false,
      predicates: parts.predicates,
      groupBy: [],
      groupingSets: sets.map((set) => [...set]),
      having: [],
      orderBy: [],
      groupByResolved: true,
    },
    nextSequence,
    columnsOf,
    columnTypeOf,
  );
  // A union's columns by name: `*` leaves out the names the engine makes.
  if (groups.select.some((item) => item.expression.kind === "wildcard"))
    groups.select = outputs.map(({ alias: name }) => ({
      alias: name,
      expression: { kind: "column", reference: name },
    }));
  const rest = { ...parts };
  delete rest.groupingSets;
  return {
    ...rest,
    base: derivedTableSource(groups, alias, nextSequence),
    joins: [],
    select,
    predicates,
    groupBy: [],
    having: [],
    orderBy,
  };
}

/**
 * GROUPING SETS desugar: one grouped block per set, combined with UNION ALL. A grouped column
 * absent from a member's set projects as NULLIF(expr, expr) — always NULL, but carrying the
 * expression's type through schema inference. GROUPING() becomes one constant bitmask per member
 * block, distinguishing columns aggregated away by the set from data NULLs.
 */
function desugarGroupingSets(
  parts: SelectBlockParts,
  nextSequence: () => number,
  columnsOf?: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  const { groupingSets, limit, offset, limitParameter, offsetParameter, ...blockParts } = parts;
  const sets = groupingSets ?? [];
  if (parts.distinct && !recordDeclaredTypes) {
    throw new TypeError("GROUPING SETS cannot be combined with SELECT DISTINCT");
  }
  if (!recordDeclaredTypes && parts.having.some(conditionReadsGroupColumns)) {
    throw new TypeError("HAVING with GROUPING SETS supports aggregate and literal conditions only");
  }
  const signatureOf = (expression: Expression): string => encodeQueryIdentity(expression);
  if (copyMeterActive()) {
    chargeSlotArrays([2 * groupingSetSlots(sets)]);
    // Every member block shares the source, joins, filters and unchanged select items by
    // reference, and each member lowers them again into its own IR.
    if (sets.length > 1) chargeSubtree(blockParts, sets.length - 1);
  }
  const sources = [blockParts.base, ...blockParts.joins];
  const sourceAliases = new Set(sources.map((source) => source.alias));
  const ownership = sourceColumnOwnership(
    blockParts.base,
    blockParts.joins,
    columnsOf,
    columnTypeOf,
  );
  const sigOfNormalized = (expression: Expression): string =>
    signatureOf(normalizeBlockGroupingExpr(expression, ownership, sourceAliases));
  const universe = new Set(sets.flat().map(signatureOf));
  const universeNormalized = new Set(sets.flat().map(sigOfNormalized));
  const universeExprBySig = new Map<string, Expression>();
  for (const expr of sets.flat()) {
    const raw = signatureOf(expr);
    if (!universeExprBySig.has(raw)) universeExprBySig.set(raw, expr);
    if (ownership !== undefined) {
      const norm = sigOfNormalized(expr);
      if (!universeExprBySig.has(norm)) universeExprBySig.set(norm, expr);
    }
  }
  const lookupCols = columnsOf ?? ((): undefined => undefined);
  const baseAliasOf = (alias: string): string => {
    const sep = alias.indexOf(NUL);
    return sep > 0 ? alias.slice(0, sep) : alias;
  };
  const aliasIndices = new Map<string, number[]>();
  blockParts.select.forEach((item, index) => {
    if (isAnonymousExpressionItem(item)) return;
    const baseName = baseAliasOf(item.alias);
    const list = aliasIndices.get(baseName);
    if (list !== undefined) list.push(index);
    else aliasIndices.set(baseName, [index]);
  });
  const selectAliases = new Set(aliasIndices.keys());
  const selectByExpr = new Map<string, number | string>();
  blockParts.select.forEach((item, index) => {
    const rawSig = signatureOf(item.expression);
    if (!selectByExpr.has(rawSig)) selectByExpr.set(rawSig, index);
    if (ownership !== undefined) {
      const normSig = sigOfNormalized(item.expression);
      if (!selectByExpr.has(normSig)) selectByExpr.set(normSig, index);
    }
  });
  const hiddenOrderItems: SelectItem[] = [];
  let hasDuplicateOrderAlias = false;
  const rewriteOrderForUnion = (expr: Expression, isTopLevel: boolean): Expression => {
    if (expr.kind === "column") {
      if (isResolvedOrderTarget(expr)) {
        const exactItem = blockParts.select.find((item) => item.alias === expr.reference);
        if (
          exactItem !== undefined &&
          (aliasIndices.get(baseAliasOf(exactItem.alias))?.length ?? 0) > 1
        ) {
          hasDuplicateOrderAlias = true;
        }
        return expr;
      }
      if (isTopLevel) {
        const colParts = columnExprParts(expr);
        if (
          colParts !== undefined &&
          colParts.qualifier === undefined &&
          selectAliases.has(colParts.column)
        ) {
          const indices = aliasIndices.get(colParts.column);
          if (indices !== undefined && indices.length > 1) {
            const firstItem = blockParts.select[indices[0] ?? 0];
            if (firstItem !== undefined) {
              const firstSig = sigOfNormalized(firstItem.expression);
              const allSame = indices.every((idx) => {
                const candidateItem = blockParts.select[idx];
                return (
                  candidateItem !== undefined &&
                  sigOfNormalized(candidateItem.expression) === firstSig
                );
              });
              if (!allSame) {
                throw new TypeError(`ORDER BY "${colParts.column}" is ambiguous`);
              }
              hasDuplicateOrderAlias = true;
            }
          }
          return expr;
        }
      }
    }
    const rawSig = signatureOf(expr);
    const normSig = ownership !== undefined ? sigOfNormalized(expr) : undefined;
    const matched =
      selectByExpr.get(rawSig) ?? (normSig !== undefined ? selectByExpr.get(normSig) : undefined);
    if (matched !== undefined) {
      const matchedAlias =
        typeof matched === "number" ? (blockParts.select[matched]?.alias ?? "") : matched;
      if (
        typeof matched === "number" &&
        (aliasIndices.get(baseAliasOf(matchedAlias))?.length ?? 0) > 1
      ) {
        hasDuplicateOrderAlias = true;
      }
      const rewritten: Expression = { kind: "column", reference: matchedAlias };
      resolvedOrderTargets.add(rewritten);
      if (matchedAlias.includes(".")) {
        rememberIdentifierSource(rewritten, [matchedAlias], [true]);
      }
      return rewritten;
    }
    if (sets.length > 1 && expr.kind === "column" && ownership !== undefined) {
      const colParts = columnExprParts(expr);
      if (colParts !== undefined && colParts.qualifier === undefined) {
        const coerced = ownership.mergedExprOf(colParts.column);
        if (coerced !== undefined) {
          const alias = mint("order", hiddenOrderItems.length + 1);
          hiddenOrderItems.push({ alias, expression: copyLowered(coerced) });
          selectByExpr.set(rawSig, alias);
          if (normSig !== undefined) selectByExpr.set(normSig, alias);
          const rewritten: Expression = { kind: "column", reference: alias };
          resolvedOrderTargets.add(rewritten);
          return rewritten;
        }
      }
    }
    if (
      sets.length > 1 &&
      (universe.has(rawSig) ||
        (normSig !== undefined && universeNormalized.has(normSig)) ||
        isAggregateCall(expr) ||
        (expr.kind === "call" && expr.name === "GROUPING"))
    ) {
      const canonical =
        universeExprBySig.get(rawSig) ??
        (normSig !== undefined ? universeExprBySig.get(normSig) : undefined) ??
        expr;
      const alias = mint("order", hiddenOrderItems.length + 1);
      hiddenOrderItems.push({ alias, expression: copyLowered(canonical) });
      selectByExpr.set(rawSig, alias);
      if (normSig !== undefined) selectByExpr.set(normSig, alias);
      const rewritten: Expression = { kind: "column", reference: alias };
      resolvedOrderTargets.add(rewritten);
      return rewritten;
    }
    if (expr.kind === "subquery" || expr.kind === "exists") return expr;
    return mapChildExpressions(expr, (child) => rewriteOrderForUnion(child, false));
  };
  const rewrittenOrderBy =
    sets.length > 1
      ? parts.orderBy.map((order) => ({
          ...order,
          expression: rewriteOrderForUnion(order.expression, true),
        }))
      : parts.orderBy;
  const hasHiddenOrder = hiddenOrderItems.length > 0;
  const needsVisibleProjection = hasHiddenOrder || hasDuplicateOrderAlias;
  const visibleInner = needsVisibleProjection
    ? blockParts.select.map((item, index) => {
        const baseName = baseAliasOf(item.alias);
        const renamed = item.alias.includes(".") || (aliasIndices.get(baseName)?.length ?? 0) > 1;
        const innerAlias = renamed ? mint("order visible", index + 1) : item.alias;
        const mapped = renamed
          ? rowSelectItem(item, { alias: innerAlias }, innerAlias)
          : rowSelectItem(item, { alias: innerAlias });
        if (renamed) {
          orderVisibleAliases.set(mapped, baseName);
        }
        return mapped;
      })
    : blockParts.select;
  const visibleAliasMap = needsVisibleProjection
    ? new Map(
        blockParts.select.map(
          (item, index) => [item.alias, visibleInner[index]?.alias ?? item.alias] as const,
        ),
      )
    : undefined;
  const remapVisibleOrderExpr = (expr: Expression, isTopLevel: boolean): Expression => {
    if (visibleAliasMap === undefined) return expr;
    if (expr.kind === "column") {
      if (isTopLevel && !isResolvedOrderTarget(expr)) {
        const colParts = columnExprParts(expr);
        if (colParts !== undefined && colParts.qualifier === undefined) {
          const indices = aliasIndices.get(colParts.column);
          if (indices !== undefined && indices.length > 0) {
            if (indices.length > 1) {
              const firstItem = blockParts.select[indices[0] ?? 0];
              if (firstItem !== undefined) {
                const firstSig = sigOfNormalized(firstItem.expression);
                const allSame = indices.every((idx) => {
                  const candidateItem = blockParts.select[idx];
                  return (
                    candidateItem !== undefined &&
                    sigOfNormalized(candidateItem.expression) === firstSig
                  );
                });
                if (!allSame) {
                  throw new TypeError(`ORDER BY "${colParts.column}" is ambiguous`);
                }
              }
            }
            const targetAlias = visibleInner[indices[0] ?? 0]?.alias;
            if (targetAlias !== undefined && targetAlias !== expr.reference) {
              const rewritten: Expression = { kind: "column", reference: targetAlias };
              resolvedOrderTargets.add(rewritten);
              return rewritten;
            }
            return expr;
          }
        }
      }
      const mapped = visibleAliasMap.get(expr.reference);
      if (mapped !== undefined && mapped !== expr.reference) {
        const rewritten: Expression = { kind: "column", reference: mapped };
        if (isResolvedOrderTarget(expr)) resolvedOrderTargets.add(rewritten);
        return rewritten;
      }
      return expr;
    }
    if (expr.kind === "subquery" || expr.kind === "exists") return expr;
    return mapChildExpressions(expr, (child) => remapVisibleOrderExpr(child, false));
  };
  const unionOrderBy =
    visibleAliasMap !== undefined
      ? rewrittenOrderBy.map((order) => ({
          ...order,
          expression: remapVisibleOrderExpr(order.expression, true),
        }))
      : rewrittenOrderBy;
  const memberSelectTemplate = [...visibleInner, ...hiddenOrderItems];
  const members = sets.map((set) => {
    const setSignatures = new Set(set.map(signatureOf));
    const setNormalized = new Set(set.map(sigOfNormalized));
    /**
     * T433: GROUPING(a, b, ...) is a bitmask saying which of its arguments this grouping set
     * aggregated away — constant per member block, so it folds to a literal here rather than
     * needing an executor of its own. The most significant bit is the first argument.
     */
    const resolveGrouping = (expression: Expression): Expression => {
      if (expression.kind === "call" && expression.name === "GROUPING") {
        if (expression.arguments.length === 0) {
          throw new TypeError("GROUPING requires at least one grouping column");
        }
        let mask = 0;
        for (const argument of expression.arguments) {
          const signature = signatureOf(argument);
          const normSig = sigOfNormalized(argument);
          if (!universe.has(signature) && !universeNormalized.has(normSig)) {
            throw new TypeError("GROUPING arguments must appear in the GROUP BY clause");
          }
          const inSet = setSignatures.has(signature) || setNormalized.has(normSig);
          mask = mask * 2 + (inSet ? 0 : 1);
        }
        // Emit the bare integer constant mask rather than MIN(mask): MIN(mask) evaluates to
        // NULL over empty input (`WHERE false`), whereas PostgreSQL returns the integer mask
        // for the empty grouping set. Empty grouping sets without another aggregate stay
        // grouped via the synthetic `HAVING COUNT(*) >= 0` predicate below.
        const literal: Expression = { kind: "literal", value: mask };
        groupingMaskLiterals.add(literal);
        return literal;
      }
      if (expression.kind === "window") return mapWindowExpression(expression, resolveGrouping);
      return mapChildExpressions(expression, resolveGrouping);
    };
    const select = memberSelectTemplate
      .map((item) => {
        const cloned = copyLowered(item.expression);
        if (
          setNormalized.size < universeNormalized.size &&
          subqueryReadsKey(
            cloned,
            (column) => {
              const signature = sigOfNormalized(column);
              return universeNormalized.has(signature) && !setNormalized.has(signature);
            },
            lookupCols,
          )
        ) {
          throw new TypeError(
            "Correlated subqueries over rolled-up GROUPING SETS columns are not supported",
          );
        }
        return {
          alias: item.alias,
          expression: resolveGrouping(cloned),
        };
      })
      .map((item) => {
        if (hasAggregate(item.expression)) return item;
        const signature = signatureOf(item.expression);
        const normSig = sigOfNormalized(item.expression);
        if (
          setSignatures.has(signature) ||
          setNormalized.has(normSig) ||
          expressionColumns(item.expression).length === 0
        ) {
          return item;
        }
        // A grouping expression this set aggregated away is NULL in every one of its groups.
        // NULLIF(e, e) is that NULL typed like e, and it substitutes for the expression wherever
        // it appears: bare (`region`) or inside a wider select expression
        // (`COALESCE(region, 'all')`, the usual rollup label). MIN over the result keeps the
        // member block grouped; the value is the same for every row of the group.
        const away = { count: 0 };
        const nullify = (expression: Expression): Expression => {
          const inner = signatureOf(expression);
          const innerNorm = sigOfNormalized(expression);
          if (
            (universe.has(inner) && !setSignatures.has(inner)) ||
            (universeNormalized.has(innerNorm) && !setNormalized.has(innerNorm))
          ) {
            away.count += 1;
            const synth: Expression = {
              kind: "call",
              name: "NULLIF",
              arguments: [copyLowered(expression), copyLowered(expression)],
            };
            if (recordDeclaredTypes) rememberRewrite(5, synth);
            return synth;
          }
          if (expression.kind === "column" && ownership !== undefined) {
            const colParts = columnExprParts(expression);
            if (colParts !== undefined && colParts.qualifier === undefined) {
              const coerced = ownership.mergedExprOf(colParts.column);
              if (coerced !== undefined) {
                return nullify(copyLowered(coerced));
              }
            }
          }
          return mapChildExpressions(expression, nullify);
        };
        const nullified = nullify(copyLowered(item.expression));
        if (away.count === 0) return item;
        const wrapped: Expression = { kind: "call", name: "MIN", arguments: [nullified] };
        if (recordDeclaredTypes) rememberRewrite(4, wrapped);
        return {
          alias: item.alias,
          expression: wrapped,
        };
      });
    const hasMemberAggregate =
      select.some((item) => hasAggregate(item.expression)) ||
      blockParts.having.some((p) => hasAggregate(p.left) || hasAggregate(p.right));
    const memberHaving: Predicate[] =
      set.length === 0 && !hasMemberAggregate
        ? [
            ...copyLowered(blockParts.having),
            {
              left: { kind: "call", name: "COUNT", arguments: [{ kind: "wildcard" }] },
              operator: ">=",
              right: { kind: "literal", value: 0 },
            },
          ]
        : copyLowered(blockParts.having);
    const memberOrderBy =
      sets.length === 1
        ? parts.orderBy.map((order) =>
            containsGrouping(order.expression)
              ? { ...order, expression: resolveGrouping(copyLowered(order.expression)) }
              : order,
          )
        : [];
    return assembleBlock(
      {
        ...blockParts,
        sql: sets.length === 1 ? parts.sql : "(grouping set)",
        select,
        having: memberHaving,
        groupBy: copyLowered(set),
        orderBy: memberOrderBy,
        ...(sets.length === 1
          ? {
              ...(limit === undefined ? {} : { limit }),
              ...(offset === undefined ? {} : { offset }),
              ...(limitParameter === undefined ? {} : { limitParameter }),
              ...(offsetParameter === undefined ? {} : { offsetParameter }),
            }
          : {}),
      },
      nextSequence,
    );
  });
  const first = members[0];
  if (members.length === 1 && first !== undefined) return first;
  const compound = compoundSelectBlock(
    parts.sql,
    members,
    members.slice(1).map(() => "union all" as const),
    {
      orderBy: unionOrderBy,
      ...(limit === undefined ? {} : { limit }),
      ...(offset === undefined ? {} : { offset }),
      ...(limitParameter === undefined ? {} : { limitParameter }),
      ...(offsetParameter === undefined ? {} : { offsetParameter }),
    },
    nextSequence,
  );
  if (!needsVisibleProjection) return compound;
  return {
    ...compound,
    select: blockParts.select.map((item, index) =>
      rowSelectItem(item, {
        expression: {
          kind: "column",
          reference: visibleInner[index]?.alias ?? item.alias,
        } satisfies Expression,
      }),
    ),
  };
}

/** Validates and assembles one select block, applying every parser desugar. */
/**
 * The select-list position a bare constant of GROUP BY, ORDER BY or DISTINCT ON names, or
 * undefined for any other expression. PostgreSQL takes no other constant there: 'x' or NULL would
 * put every row in one group (next/ only).
 */
function selectListPosition(
  expression: Expression,
  clause: string,
  width: number,
): number | undefined {
  const negated = isUnaryMinus(expression);
  const constant = negated && expression.kind === "binary" ? expression.right : expression;
  // `DATE '…'`, `TIMESTAMP '…'` are casts.
  if (
    constant.kind !== "literal" ||
    constant.sqlDomain !== undefined ||
    constant.timestamp === true
  )
    return undefined;
  const { value } = constant;
  if (
    typeof value !== "number" ||
    !Number.isInteger(value) ||
    constant.decimal === true ||
    value > 2 ** 31 - 1
  )
    throw new TypeError(`non-integer constant in ${clause}`);
  if (negated || value < 1 || value > width)
    throw new TypeError(
      `${clause} position ${negated ? "-" : ""}${String(value)} is not in select list`,
    );
  return value;
}

/** Resolves ORDER BY ordinals (ORDER BY 2) to the matching select item's output alias. */
function resolveOrderByOrdinals(
  orderBy: CompiledQuery["orderBy"],
  select: readonly SelectItem[],
): CompiledQuery["orderBy"] {
  return orderBy.map((order) => {
    if (
      recordDeclaredTypes &&
      !groupingMaskLiterals.has(order.expression) &&
      !select.some((item) => item.expression.kind === "wildcard")
    )
      selectListPosition(order.expression, "ORDER BY", select.length);
    if (order.expression.kind !== "literal" || typeof order.expression.value !== "number") {
      return order;
    }
    const ordinal = order.expression.value;
    if (select.some((item) => item.expression.kind === "wildcard")) {
      throw new TypeError("ORDER BY ordinals cannot be used with SELECT *");
    }
    const item = Number.isInteger(ordinal) ? select[ordinal - 1] : undefined;
    if (item === undefined) {
      throw new TypeError(`ORDER BY ordinal is out of range: ${String(ordinal)}`);
    }
    const expression: Expression = { kind: "column", reference: item.alias };
    resolvedOrderTargets.add(expression);
    if (item.alias.includes(".")) {
      rememberIdentifierSource(expression, [item.alias], [true]);
    }
    return { ...order, expression };
  });
}

/**
 * `SELECT id FROM people AS p ORDER BY p.id`: a qualified sort key that names the same source
 * column the select list carries unqualified sorts by that output. Only a qualifier that is one
 * of the block's own sources counts, and only when exactly one selected column matches, so an
 * ambiguous or misspelled reference still fails in resolution.
 *
 * Under USING an unqualified merged name is the merged column, which is one side's column only
 * where PostgreSQL builds it from that side: the left input's under INNER and LEFT joins (a RIGHT
 * join reaches here mirrored, its right input first), and neither under FULL (COALESCE). So
 * `a.k` names the selected merged `k` for the side that supplies it, and keeps naming its own
 * column otherwise. NATURAL joins merge names not known before schema binding: there no
 * qualified key is rewritten.
 */
function resolveOrderQualifiers(
  orderBy: CompiledQuery["orderBy"],
  select: readonly SelectItem[],
  base: TableSource,
  joins: readonly JoinPlan[],
): CompiledQuery["orderBy"] {
  const sourceAliases = [base, ...joins].map((source) => source.alias);
  const natural = joins.some((join) => join.natural === true);
  const merged = new Set(joins.flatMap((join) => join.using ?? []));
  // The source the merged columns are, for one INNER or LEFT USING join; otherwise none.
  const [only, ...more] = joins;
  const owner =
    only !== undefined &&
    more.length === 0 &&
    only.using !== undefined &&
    only.full !== true &&
    (only.kind === "inner" || only.kind === "left")
      ? base.alias
      : undefined;
  return orderBy.map((order) => {
    const expression = order.expression;
    if (expression.kind !== "column") return order;
    if (isResolvedOrderTarget(expression)) return order;
    const exprParts = columnExprParts(expression);
    if (exprParts?.qualifier === undefined) return order;
    // A selected column referenced exactly as written orders by that output column: a wildcard
    // expansion reads `p.name` but names the output `name`.
    const exact = select.find((item) => {
      if (item.expression.kind !== "column") return false;
      const itemParts = columnExprParts(item.expression);
      return (
        itemParts !== undefined &&
        itemParts.qualifier === exprParts.qualifier &&
        itemParts.column === exprParts.column
      );
    });
    if (exact !== undefined) {
      const rewritten: Expression = { kind: "column", reference: exact.alias };
      resolvedOrderTargets.add(rewritten);
      if (exact.alias.includes(".")) {
        rememberIdentifierSource(rewritten, [exact.alias], [true]);
      }
      return { ...order, expression: rewritten };
    }
    const qualifier = exprParts.qualifier;
    const column = exprParts.column;
    if (natural || !sourceAliases.includes(qualifier)) return order;
    if (merged.has(column) && qualifier !== owner) return order;
    const matches = select.filter((item) => {
      if (item.expression.kind !== "column") return false;
      const itemParts = columnExprParts(item.expression);
      return (
        itemParts !== undefined && itemParts.qualifier === undefined && itemParts.column === column
      );
    });
    const match = matches.length === 1 ? matches[0] : undefined;
    if (match === undefined) return order;
    const rewritten: Expression = { kind: "column", reference: match.alias };
    resolvedOrderTargets.add(rewritten);
    if (match.alias.includes(".")) {
      rememberIdentifierSource(rewritten, [match.alias], [true]);
    }
    return { ...order, expression: rewritten };
  });
}

/**
 * Resolves GROUP BY items the way PostgreSQL does: an integer literal is a select-list ordinal,
 * and a bare name that is an output alias — but not itself the selected column of that name —
 * stands for the aliased expression. `GROUP BY 1` and `GROUP BY bucket` over
 * `SELECT FLOOR(amount / 25) AS bucket` therefore group by the expression.
 *
 * A name that is both an alias and an input column is the input column, in PostgreSQL and SQLite
 * alike: `SELECT LOWER(status) AS status … GROUP BY status` groups by the stored `status`, and
 * `SELECT 10 AS qty … GROUP BY qty` keeps one row per stored qty. Which names are input columns
 * needs the source schemas: `sourceHasColumn` answers undefined while a source's columns are
 * still unknown, and the result is then undefined so the caller holds the block until binding.
 */
function resolveGroupByReferences(
  groupBy: readonly Expression[],
  select: readonly SelectItem[],
  sourceHasColumn: (name: string) => boolean | undefined,
): Expression[] | undefined {
  const resolved: Expression[] = [];
  for (const expression of groupBy) {
    if (recordDeclaredTypes && !select.some((item) => item.expression.kind === "wildcard"))
      selectListPosition(expression, "GROUP BY", select.length);
    if (expression.kind === "literal" && typeof expression.value === "number") {
      const ordinal = expression.value;
      const item = Number.isInteger(ordinal) ? select[ordinal - 1] : undefined;
      if (item === undefined) {
        throw new TypeError(`GROUP BY ordinal is out of range: ${String(ordinal)}`);
      }
      if (hasAggregate(item.expression) || containsWindow(item.expression)) {
        throw new TypeError(
          `${containsWindow(item.expression) ? "window" : "aggregate"} functions are not allowed in GROUP BY`,
        );
      }
      resolved.push(copyLowered(item.expression));
      continue;
    }
    if (expression.kind !== "column") {
      resolved.push(expression);
      continue;
    }
    const parts = columnExprParts(expression);
    if (parts === undefined || parts.qualifier !== undefined) {
      resolved.push(expression);
      continue;
    }
    const colName = parts.column;
    const aliased = select.filter((item) => item.alias === colName);
    const item = aliased.length === 1 ? aliased[0] : undefined;
    if (
      item === undefined ||
      item.expression.kind === "wildcard" ||
      hasAggregate(item.expression) ||
      containsWindow(item.expression) ||
      // `SELECT region … GROUP BY region` names the same column either way.
      (item.expression.kind === "column" &&
        encodeQueryIdentity(item.expression) === encodeQueryIdentity(expression))
    ) {
      resolved.push(expression);
      continue;
    }
    const inputColumn = sourceHasColumn(colName);
    if (inputColumn === undefined) return undefined;
    resolved.push(inputColumn ? expression : copyLowered(item.expression));
  }
  return resolved;
}

/**
 * Whether a block's sources expose a column name: true or false once every source's columns are
 * known, undefined while a base table's columns still wait on the catalog.
 */
function sourceColumnPresence(
  sources: readonly TableSource[],
  columnsOf: ((tableName: string) => readonly string[] | undefined) | undefined,
): (name: string) => boolean | undefined {
  const unknownTable = (): undefined => undefined;
  const lists = sources.map(
    (source) => source.columnAliases ?? sourceWildcardColumns(source, columnsOf ?? unknownTable),
  );
  return (name) => {
    if (lists.some((columns) => columns?.includes(name) === true)) return true;
    return lists.some((columns) => columns === undefined) ? undefined : false;
  };
}

/**
 * One spelling per grouped column. PostgreSQL resolves `SELECT col0 … GROUP BY t.col0` and
 * `SELECT t.col0 + 1 … GROUP BY col0` to the same column before it checks that every selected
 * column is grouped. Both executors match a select expression to its grouping key by the
 * expression's exact spelling, so the GROUP BY's spelling wins: a reference in the select list,
 * HAVING, ORDER BY, or another grouping set that `resolve` maps to the same column is respelled
 * to it. An ORDER BY name that is an output alias keeps that meaning, and a nested block resolves
 * its own names. `resolve` names the column a reference denotes (`alias.column`), or undefined
 * when the block cannot tell: an outer reference, or an unqualified name across several sources
 * before the schemas are known. Returns the same object when nothing needed respelling.
 */
export function columnExprParts(
  expression: Extract<Expression, { kind: "column" }>,
): { qualifier?: string; column: string } | undefined {
  const idSrc = identifierSource(expression);
  if (idSrc !== undefined) {
    const [first, second] = idSrc.parts;
    if (idSrc.parts.length === 1 && first !== undefined) return { column: first };
    if (idSrc.parts.length === 2 && first !== undefined && second !== undefined) {
      return { qualifier: first, column: second };
    }
    return undefined;
  }
  const separator = expression.reference.indexOf(".");
  if (separator === -1) return { column: expression.reference };
  return {
    qualifier: expression.reference.slice(0, separator),
    column: expression.reference.slice(separator + 1),
  };
}

function unifyGroupedReferences<
  T extends Pick<CompiledQuery, "select" | "groupBy" | "having" | "orderBy"> & {
    groupingSets?: Expression[][];
  },
>(
  block: T,
  resolve: (expression: Extract<Expression, { kind: "column" }>) => string | undefined,
): T {
  if (copyMeterActive() && block.groupingSets !== undefined)
    chargeSlotArrays([3 * (block.groupBy.length + groupingSetSlots(block.groupingSets))]);
  const groupingColumns: Array<Extract<Expression, { kind: "column" }>> = [];
  const collectGroupingColumns = (expression: Expression): void => {
    if (expression.kind === "column") {
      groupingColumns.push(expression);
      return;
    }
    if (expression.kind === "subquery" || expression.kind === "exists") return;
    if (expression.kind === "window") {
      if (expression.argument !== undefined) collectGroupingColumns(expression.argument);
      for (const p of expression.partitionBy) collectGroupingColumns(p);
      for (const o of expression.orderBy) collectGroupingColumns(o.expression);
      return;
    }
    for (const child of childExpressions(expression)) collectGroupingColumns(child);
  };
  for (const expression of block.groupBy) collectGroupingColumns(expression);
  for (const set of block.groupingSets ?? []) {
    for (const expression of set) collectGroupingColumns(expression);
  }
  if (groupingColumns.length === 0) return block;
  // Syntax alone says whether any reference could be another spelling of a grouped column:
  // one outside the GROUP BY spellings whose bare name a grouping reference shares. Nothing to
  // do is the common case, and it must not cost a schema lookup or a rebuilt tree.
  const spelled = new Set<string>();
  const bareNames = new Set<string>();
  let duplicateGroupBareName = false;
  for (const col of groupingColumns) {
    const id = encodeQueryIdentity(col);
    const isNew = !spelled.has(id);
    spelled.add(id);
    const parts = columnExprParts(col);
    const bare = parts?.column ?? bareColumnName(col.reference);
    if (isNew && bareNames.has(bare)) duplicateGroupBareName = true;
    bareNames.add(bare);
  }
  const candidate = (expression: Expression): boolean => {
    if (expression.kind === "column") {
      if (spelled.has(encodeQueryIdentity(expression))) return false;
      if (rowFieldSource(expression) !== undefined) return true;
      const parts = columnExprParts(expression);
      return parts !== undefined && bareNames.has(parts.column);
    }
    if (expression.kind === "subquery" || expression.kind === "exists") return false;
    if (expression.kind === "window") {
      return (
        (expression.argument !== undefined && candidate(expression.argument)) ||
        expression.partitionBy.some(candidate) ||
        expression.orderBy.some((order) => candidate(order.expression))
      );
    }
    return childExpressions(expression).some(candidate);
  };
  const aliases = new Set(block.select.map((item) => item.alias));
  const isOrderAlias = (expression: Expression): boolean => {
    if (expression.kind !== "column") return false;
    if (isResolvedOrderTarget(expression)) return true;
    const parts = columnExprParts(expression);
    return parts !== undefined && parts.qualifier === undefined && aliases.has(parts.column);
  };
  const orderCandidates = block.orderBy.filter((order) => !isOrderAlias(order.expression));
  if (
    !duplicateGroupBareName &&
    !block.select.some((item) => candidate(item.expression)) &&
    !block.having.some((predicate) => candidate(predicate.left) || candidate(predicate.right)) &&
    !orderCandidates.some((order) => candidate(order.expression))
  ) {
    return block;
  }
  const spellings = new Map<string, Extract<Expression, { kind: "column" }>>();
  for (const col of groupingColumns) {
    const column = resolve(col);
    if (column !== undefined && !spellings.has(column)) spellings.set(column, col);
  }
  if (spellings.size === 0) return block;
  let respelled = 0;
  const respell = (expression: Expression): Expression => {
    if (expression.kind === "column") {
      const column = resolve(expression);
      const spelling = column === undefined ? undefined : spellings.get(column);
      if (
        spelling === undefined ||
        encodeQueryIdentity(spelling) === encodeQueryIdentity(expression)
      ) {
        return expression;
      }
      respelled += 1;
      return clonePlanTree(spelling);
    }
    if (expression.kind === "subquery" || expression.kind === "exists") return expression;
    if (expression.kind === "window") {
      return mapWindowExpression(expression, respell);
    }
    return mapChildExpressions(expression, respell);
  };
  const unified: T = {
    ...block,
    select: block.select.map((item) =>
      rowSelectItem(item, { expression: respell(item.expression) }),
    ),
    groupBy: block.groupBy.map(respell),
    having: block.having.map((predicate) => ({
      ...predicate,
      left: respell(predicate.left),
      right: respell(predicate.right),
    })),
    orderBy: block.orderBy.map((order) => {
      if (isOrderAlias(order.expression)) return order;
      if (order.expression.kind === "column") {
        const origParts = columnExprParts(order.expression);
        if (origParts?.qualifier !== undefined) {
          const column = resolve(order.expression);
          const spelling = column === undefined ? undefined : spellings.get(column);
          if (spelling !== undefined) {
            const spellParts = columnExprParts(spelling);
            if (spellParts?.qualifier === undefined && aliases.has(spellParts?.column ?? "")) {
              return order;
            }
          }
        }
      }
      return { ...order, expression: respell(order.expression) };
    }),
    ...(block.groupingSets === undefined
      ? {}
      : { groupingSets: chargedSets(block.groupingSets).map((set) => set.map(respell)) }),
  };
  return respelled > 0 ? unified : block;
}

function bareColumnName(reference: string): string {
  const separator = reference.indexOf(".");
  return separator === -1 ? reference : reference.slice(separator + 1);
}

/**
 * The parse-time half of unifyGroupedReferences: with one source every name is that source's,
 * so `alias.column` and `column` unify without a schema. A block over several sources waits
 * for unifyPlanGroupedReferences at an execution entry, where the schemas say which source an
 * unqualified name belongs to.
 */
function unifyBlockGroupedReferences(
  parts: SelectBlockParts,
  columnsOf?: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): SelectBlockParts {
  const ownership = sourceColumnOwnership(parts.base, parts.joins, columnsOf, columnTypeOf);
  if (ownership === undefined) return parts;
  const sources = [parts.base, ...parts.joins];
  const sourceAliases = new Set(sources.map((source) => source.alias));
  return unifyGroupedReferences(parts, (expression) => {
    const colParts = columnExprParts(expression);
    if (colParts === undefined) return undefined;
    if (colParts.qualifier !== undefined) {
      return sourceAliases.has(colParts.qualifier)
        ? `${colParts.qualifier}\0${colParts.column}`
        : undefined;
    }
    const owner = ownership.ownerOf(colParts.column);
    return owner === undefined ? undefined : `${owner}\0${colParts.column}`;
  });
}

/**
 * The execution-time half of unifyGroupedReferences for a block over several sources: an
 * unqualified name is the column of the one source that has it, which only the schemas know.
 */
export function unifyPlanGroupedReferences(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  if (plan.joins.length === 0 || plan.groupBy.length === 0) return plan;
  const sources = [plan.base, ...plan.joins];
  const aliases = new Set(sources.map((source) => source.alias));
  let columnsBySource: Map<string, readonly string[]> | undefined;
  let ownership: SourceColumnOwnership | undefined;
  let ownershipLoaded = false;
  const loadColumns = (): Map<string, readonly string[]> => {
    columnsBySource ??= new Map(
      sources.map((source) => [source.alias, sourceEffectiveColumns(source, columnsOf) ?? []]),
    );
    return columnsBySource;
  };
  const loadOwnership = (): SourceColumnOwnership | undefined => {
    if (!ownershipLoaded) {
      ownership = sourceColumnOwnership(plan.base, plan.joins, columnsOf, columnTypeOf);
      ownershipLoaded = true;
    }
    return ownership;
  };
  return unifyGroupedReferences(plan, (expression) => {
    const field = rowFieldSource(expression);
    if (field !== undefined) {
      const colName = loadColumns().get(field.qualifier)?.[field.ordinal];
      return colName === undefined ? undefined : `${field.qualifier}\0${colName}`;
    }
    const colParts = columnExprParts(expression);
    if (colParts === undefined) return undefined;
    if (colParts.qualifier !== undefined) {
      return aliases.has(colParts.qualifier)
        ? `${colParts.qualifier}\0${colParts.column}`
        : undefined;
    }
    const owner = loadOwnership()?.ownerOf(colParts.column);
    return owner === undefined ? undefined : `${owner}\0${colParts.column}`;
  });
}

/**
 * PostgreSQL's DISTINCT ON rule (parse_clause.c transformDistinctOnClause): ORDER BY must lead
 * with the DISTINCT ON expressions. Once an ORDER BY item that is not one of them appears, no
 * later item may be one, and every DISTINCT ON expression must already have appeared — else
 * 42P10. A repeated ORDER BY target is dropped first. Both sides are compared after output-alias
 * and ordinal resolution. Names are not bound
 * to sources yet, so two columns with the same bare name count as the same expression: that can
 * only let a mismatch through, never refuse a valid query.
 */
function assertDistinctOnLeadsOrder(
  distinctOn: readonly Expression[],
  orderBy: CompiledQuery["orderBy"],
  select: readonly SelectItem[],
  resolveAlias: (expression: Expression) => Expression,
): void {
  if (orderBy.length === 0) return;
  const resolve = (expression: Expression): Expression => {
    if (
      expression.kind === "literal" &&
      typeof expression.value === "number" &&
      Number.isInteger(expression.value)
    ) {
      const item = select[expression.value - 1];
      if (item !== undefined && item.expression.kind !== "wildcard") return item.expression;
    }
    return resolveAlias(expression);
  };
  // Two spellings are one target when they are the same expression with each column reference
  // naming the same column: `b.id + 0` and `id + 0` may (names are not bound to sources yet, so
  // a bare name matches any qualifier), but `a.id + 0` and `b.id + 0` never do — they read
  // different sources even when the column names agree (review B6 stream A 2, finding 4).
  const bareColumns = (expression: Expression): Expression =>
    expression.kind === "column"
      ? { kind: "column", reference: expression.reference.split(".").at(-1) ?? "" }
      : mapChildExpressions(expression, bareColumns);
  const qualifier = (reference: string) => {
    const dot = reference.lastIndexOf(".");
    return dot === -1 ? undefined : reference.slice(0, dot);
  };
  const same = (left: Expression, right: Expression) => {
    if (encodeQueryIdentity(bareColumns(left)) !== encodeQueryIdentity(bareColumns(right)))
      return false;
    // Same shape, so the references pair up in order.
    const rightColumns = expressionColumns(right);
    return expressionColumns(left).every((reference, index) => {
      const a = qualifier(reference);
      const b = qualifier(rightColumns[index] ?? "");
      return a === undefined || b === undefined || a === b;
    });
  };
  const keys = distinctOn.map(resolve);
  const covered: Expression[] = [];
  const seen: Expression[] = [];
  let skipped = false;
  const refuse = (): never => {
    throw new TypeError("SELECT DISTINCT ON expressions must match initial ORDER BY expressions");
  };
  for (const order of orderBy) {
    const expression = resolve(order.expression);
    // A repeated sort target is dropped from the sort list, as PostgreSQL does.
    if (seen.some((earlier) => same(earlier, expression))) continue;
    seen.push(expression);
    if (keys.some((key) => same(key, expression))) {
      if (skipped) refuse();
      covered.push(expression);
    } else skipped = true;
  }
  if (skipped && keys.some((key) => !covered.some((expression) => same(key, expression)))) refuse();
}

/**
 * FULL OUTER JOIN desugars into UNION ALL of two left joins: the plain left join carries every
 * base row (matched or not), and the swapped left join filtered to a NULL-extended base side
 * carries the joined source's unmatched rows. Sound because an equality join key never matches
 * NULL, so "base side IS NULL" identifies exactly the null-extended rows.
 */
/** Materialize joined columns first so grouping, DISTINCT, windows, and filters compose. */
function desugarComposedFullJoin(
  parts: SelectBlockParts,
  join: JoinPlan,
  nextSequence: () => number,
): CompiledQuery {
  const marker = mint("full marker", nextSequence());
  const plain = {
    sql: parts.sql,
    distinct: false,
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
  const marked = derivedTableSource(
    assembleBlock(
      {
        ...plain,
        base: parts.base,
        joins: [],
        select: [
          { expression: { kind: "wildcard", table: parts.base.alias }, alias: "*" },
          { expression: { kind: "literal", value: 1 }, alias: marker },
        ],
      },
      nextSequence,
    ),
    parts.base.alias,
    nextSequence,
  );
  const columns = new Map<string, string>();
  const gather = (expression: Expression): void => {
    if (expression.kind === "column" && !columns.has(expression.reference))
      columns.set(expression.reference, mint("full column", columns.size));
    for (const child of childExpressions(expression)) gather(child);
  };
  for (const item of parts.select) gather(item.expression);
  for (const expression of parts.groupBy) gather(expression);
  for (const set of parts.groupingSets ?? []) for (const expression of set) gather(expression);
  for (const predicate of [...parts.predicates, ...parts.having]) {
    gather(predicate.left);
    gather(predicate.right);
  }
  const outputs = new Set(parts.select.map((item) => item.alias));
  for (const order of parts.orderBy)
    if (order.expression.kind !== "column" || !outputs.has(order.expression.reference))
      gather(order.expression);
  const select: SelectItem[] = [...columns].map(([reference, alias]) => ({
    expression: { kind: "column", reference },
    alias,
  }));
  if (select.length === 0)
    select.push({ expression: { kind: "literal", value: 1 }, alias: mint("full row") });
  const { full, kind, left, right, on, ...rightSource } = join;
  void full;
  void kind;
  const matched = assembleBlock(
    {
      ...plain,
      base: marked,
      joins: [{ ...rightSource, kind: "left", left, right, ...(on === undefined ? {} : { on }) }],
      select,
    },
    nextSequence,
  );
  const unmatched = assembleBlock(
    {
      ...plain,
      base: rightSource,
      joins: [{ ...marked, kind: "left", left, right, ...(on === undefined ? {} : { on }) }],
      select,
      predicates: [
        {
          left: { kind: "column", reference: `${marked.alias}.${marker}` },
          operator: "IS NULL",
          right: { kind: "literal", value: null },
        },
      ],
    },
    nextSequence,
  );
  const combined = compoundSelectBlock(
    parts.sql,
    [matched, unmatched],
    ["union all"],
    { orderBy: [] },
    nextSequence,
  );
  const source = derivedTableSource(combined, mint("full result", nextSequence()), nextSequence);
  const rewrite = (expression: Expression): Expression => {
    if (expression.kind === "column") {
      const column = columns.get(expression.reference);
      if (column !== undefined) return { kind: "column", reference: `${source.alias}.${column}` };
    }
    return mapChildExpressions(expression, rewrite);
  };
  return assembleBlock(
    {
      ...parts,
      base: source,
      joins: [],
      select: parts.select.map((item) =>
        rowSelectItem(item, { expression: rewrite(item.expression) }),
      ),
      predicates: parts.predicates.map((predicate) => ({
        ...predicate,
        left: rewrite(predicate.left),
        right: rewrite(predicate.right),
      })),
      groupBy: parts.groupBy.map(rewrite),
      having: parts.having.map((predicate) => ({
        ...predicate,
        left: rewrite(predicate.left),
        right: rewrite(predicate.right),
      })),
      orderBy: parts.orderBy.map((order) => ({
        ...order,
        expression:
          order.expression.kind === "column" && outputs.has(order.expression.reference)
            ? order.expression
            : rewrite(order.expression),
      })),
      ...(parts.groupingSets === undefined
        ? {}
        : { groupingSets: chargedSets(parts.groupingSets).map((set) => set.map(rewrite)) }),
    },
    nextSequence,
  );
}

function desugarFullJoin(parts: SelectBlockParts, nextSequence: () => number): CompiledQuery {
  // NATURAL's merged columns are known only at schema binding, after this rewrite; refused
  // rather than run with no join condition.
  if (parts.joins[0]?.natural === true)
    throw new TypeError(
      "NATURAL FULL JOIN is not supported; name the shared columns: FULL JOIN … USING (columns)",
    );
  if (parts.joins[0]?.using !== undefined) parts = mergeFullJoinUsing(parts);
  const join = parts.joins[0];
  if (parts.joins.length !== 1 || join?.full !== true) {
    throw new TypeError("FULL JOIN is only supported as the sole join");
  }
  if (parts.select.some((item) => item.expression.kind === "wildcard")) {
    throw new TypeError("FULL JOIN cannot be combined with SELECT *");
  }
  if (
    parts.groupBy.length > 0 ||
    parts.having.length > 0 ||
    parts.distinct ||
    parts.select.some((item) => hasAggregate(item.expression) || containsWindow(item.expression))
  ) {
    return desugarComposedFullJoin(parts, join, nextSequence);
  }
  if (join.on !== undefined) {
    return desugarComposedFullJoin(parts, join, nextSequence);
  }
  // The UNION ALL this desugars into resolves ORDER BY against the compound's output columns,
  // where the branches' table aliases no longer exist. Qualified references that name a select
  // item are rewritten to its output alias, and everything else — expressions, and columns the
  // select list does not carry — takes the shared hidden-column desugar, which re-enters this
  // function with alias-only ordering. A qualified name is always an input column (PostgreSQL:
  // output names cannot be qualified), so `c.id` names the item selecting `c.id`, never another
  // source's column that happens to be output as `id`.
  const outputAlias = (reference: string): string | undefined =>
    parts.select.find(
      (item) =>
        item.alias === reference ||
        (item.expression.kind === "column" && item.expression.reference === reference),
    )?.alias;
  parts = {
    ...parts,
    orderBy: parts.orderBy.map((order) => {
      if (order.expression.kind !== "column" || !order.expression.reference.includes(".")) {
        return order;
      }
      const alias = outputAlias(order.expression.reference);
      if (alias === undefined) return order;
      return { ...order, expression: { kind: "column" as const, reference: alias } };
    }),
  };
  if (parts.orderBy.some((order) => orderNeedsHiddenColumn(order.expression, parts))) {
    return assembleOrderByExpressionBlock(parts, nextSequence);
  }
  // `on` is absent here: the guard above rejected non-equi conditions.
  const { full, kind, left, right, ...joinSource } = join;
  void full;
  void kind;
  const { limit, offset, limitParameter, offsetParameter, ...blockParts } = parts;
  const baseSide = expressionAliases(left).has(join.alias) ? right : left;
  const matched = assembleBlock(
    {
      ...blockParts,
      sql: "(full join left)",
      joins: [{ ...joinSource, kind: "left", left, right }],
      orderBy: [],
    },
    nextSequence,
  );
  const unmatchedRight = assembleBlock(
    {
      ...blockParts,
      sql: "(full join right)",
      base: joinSource,
      joins: [{ ...parts.base, kind: "left", left, right }],
      predicates: [
        ...parts.predicates,
        { left: baseSide, operator: "IS NULL", right: { kind: "literal", value: null } },
      ],
      orderBy: [],
    },
    nextSequence,
  );
  return compoundSelectBlock(
    parts.sql,
    [matched, unmatchedRight],
    ["union all"],
    {
      orderBy: parts.orderBy,
      ...(limit === undefined ? {} : { limit }),
      ...(offset === undefined ? {} : { offset }),
      ...(limitParameter === undefined ? {} : { limitParameter }),
      ...(offsetParameter === undefined ? {} : { offsetParameter }),
    },
    nextSequence,
  );
}

/**
 * The raw block, held until schema binding expands it and lowers it through assembleSelectBlock
 * again (bindPendingSelectShapes).
 */
function pendingSelectBlock(parts: SelectBlockParts): CompiledQuery {
  const wildcard = parts.select.some((item) => item.expression.kind === "wildcard");
  return {
    sql: parts.sql,
    base: parts.base,
    joins: parts.joins,
    select: parts.select,
    predicates: parts.predicates,
    groupBy: parts.groupBy,
    having: parts.having,
    orderBy: parts.orderBy,
    ...(parts.limit === undefined ? {} : { limit: parts.limit }),
    ...(parts.offset === undefined ? {} : { offset: parts.offset }),
    ...(parts.limitParameter === undefined ? {} : { limitParameter: parts.limitParameter }),
    ...(parts.offsetParameter === undefined ? {} : { offsetParameter: parts.offsetParameter }),
    ...(parts.limitWithTies === true ? { limitWithTies: true } : {}),
    pendingSelectShape: {
      distinct: parts.distinct,
      ...(parts.groupingSets === undefined
        ? {}
        : { groupingSets: clonePlanTree(parts.groupingSets) }),
    },
    ...(parts.distinct && wildcard ? { distinctWildcard: true } : {}),
  };
}

/**
 * PostgreSQL's 42712: one FROM level (with a parenthesized join group's members, and an UPDATE or
 * DELETE target beside its FROM / USING sources) names each source once. A second `a` would
 * otherwise make `a.x` mean whichever source resolution meets first.
 */
function assertDistinctSourceNames(sources: readonly TableSource[], target?: string): void {
  const seen = new Set<string>(target === undefined ? [] : [target]);
  for (const source of sources) {
    if (seen.has(source.alias))
      throw new TypeError(`table name "${source.alias}" specified more than once`);
    seen.add(source.alias);
  }
}

interface LegacyAssemblyHooks {
  readonly annotateWindowTimestampText: (
    sources: readonly TableSource[],
    select: SelectItem[],
  ) => void;
  readonly desugarFullJoin: (parts: SelectBlockParts, nextSequence: () => number) => CompiledQuery;
}

let activeLegacyAssemblyHooks: LegacyAssemblyHooks | undefined;

function withLegacyAssemblyHooks<T>(hooks: LegacyAssemblyHooks | undefined, run: () => T): T {
  const previous = activeLegacyAssemblyHooks;
  activeLegacyAssemblyHooks = hooks;
  try {
    return run();
  } finally {
    activeLegacyAssemblyHooks = previous;
  }
}

function legacyAssemblyHooks(): LegacyAssemblyHooks {
  return {
    annotateWindowTimestampText: legacyAnnotateWindowTimestampText,
    desugarFullJoin,
  };
}

function legacyAnnotateWindowTimestampText(
  sources: readonly TableSource[],
  select: SelectItem[],
): void {
  const datetimeResolver = sourcesDatetimeResolver(sources, undefined);
  for (const item of select) {
    item.expression = annotateTimestampText(item.expression, datetimeResolver);
  }
}

function assembleBlock(parts: SelectBlockParts, nextSequence: () => number): CompiledQuery {
  return lowerSelectBlock(parts, nextSequence, undefined);
}

export function assembleSelectBlock(
  parts: SelectBlockParts,
  nextSequence: () => number,
): CompiledQuery {
  return withLegacyAssemblyHooks(legacyAssemblyHooks(), () =>
    lowerSelectBlock(parts, nextSequence, undefined),
  );
}

/**
 * assembleSelectBlock with the source schemas, when they are known: schema binding passes them so
 * a GROUP BY name that is both an alias and an input column can resolve.
 */
function lowerSelectBlock(
  parts: SelectBlockParts,
  nextSequence: () => number,
  columnsOf: ((tableName: string) => readonly string[] | undefined) | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  if (parts.select.some((item) => item.expression.kind === "wildcard")) {
    // A wildcard's width and names come from source schemas, but ordinals, hidden ORDER BY
    // columns, DISTINCT grouping, windows, grouping sets, and FULL JOIN lowering all depend on
    // that width. Preserve the raw block until schema binding instead of teaching each lowering
    // a different late wildcard exception.
    return pendingSelectBlock(parts);
  }
  if (parts.groupByResolved !== true) {
    const sourceHasColumn = sourceColumnPresence([parts.base, ...parts.joins], columnsOf);
    const groupBy = resolveGroupByReferences(parts.groupBy, parts.select, sourceHasColumn);
    const groupingSets = (parts.groupingSets && chargedSets(parts.groupingSets))?.map((set) =>
      resolveGroupByReferences(set, parts.select, sourceHasColumn),
    );
    if (groupBy === undefined || groupingSets?.includes(undefined) === true) {
      // A GROUP BY name that is an output alias and may also be an input column: which one it
      // means waits on the source schemas, as a wildcard's width does.
      return pendingSelectBlock(parts);
    }
    parts = {
      ...parts,
      groupBy,
      ...(groupingSets === undefined
        ? {}
        : { groupingSets: groupingSets.filter((set) => set !== undefined) }),
      // Lowering re-enters this function with these parts (DISTINCT over a grouped block,
      // grouping-set members); a substituted constant must not be read as an ordinal again.
      groupByResolved: true,
    };
  }
  if (parts.orderByOrdinalsResolved !== true) {
    parts = {
      ...parts,
      orderBy: resolveOrderByOrdinals(parts.orderBy, parts.select),
      orderByOrdinalsResolved: true,
    };
  }
  parts = {
    ...parts,
    orderBy: resolveOrderQualifiers(parts.orderBy, parts.select, parts.base, parts.joins),
  };
  if (
    recordDeclaredTypes &&
    parts.groupingSets === undefined &&
    [
      ...parts.select.map((item) => item.expression),
      ...parts.having.flatMap(({ left, right }) => [left, right]),
      ...parts.orderBy.map((order) => order.expression),
    ].some(containsGrouping)
  )
    // GROUPING over a plain GROUP BY: one set, which leaves no key out.
    parts = { ...parts, groupingSets: [parts.groupBy], groupBy: [] };
  if (
    recordDeclaredTypes &&
    columnsOf === undefined &&
    parts.groupingSets !== undefined &&
    parts.groupingSets.length > 0 &&
    parts.joins.some((join) => join.using !== undefined || join.natural === true)
  ) {
    return pendingSelectBlock(parts);
  }
  parts = unifyBlockGroupedReferences(parts, columnsOf, columnTypeOf);
  // Typed lowering has a native FULL join; only the shipped 0.x execution path needs its UNION desugar.
  if (
    !recordDeclaredTypes &&
    activeLegacyAssemblyHooks !== undefined &&
    parts.joins.some((join) => join.full === true)
  ) {
    return activeLegacyAssemblyHooks.desugarFullJoin(parts, nextSequence);
  }
  if (parts.groupingSets !== undefined && parts.groupingSets.length > 0) {
    const sources = [parts.base, ...parts.joins];
    const sourceAliases = new Set(sources.map((source) => source.alias));
    const ownership = sourceColumnOwnership(parts.base, parts.joins, columnsOf, columnTypeOf);
    if (columnsOf === undefined && parts.joins.length > 0 && ownership === undefined) {
      return pendingSelectBlock(parts);
    }
    const sourceByAlias = new Map(sources.map((source) => [source.alias, source]));
    const selectAliases = new Set(
      parts.select
        .filter((item) => !isAnonymousExpressionItem(item))
        .map((item) => {
          const sep = item.alias.indexOf(NUL);
          return sep > 0 ? item.alias.slice(0, sep) : item.alias;
        }),
    );
    const lookupCols = columnsOf ?? ((): undefined => undefined);
    const allGroups = recordDeclaredTypes && readsAllGroups(parts);
    if (columnsOf === undefined && (allGroups || parts.groupingSets.length > 1)) {
      const subBlockNeedsSchema = (sub: CompiledQuery): boolean => {
        for (const s of [sub.base, ...sub.joins]) {
          if (s.columnAliases === undefined && sourceWildcardColumns(s, lookupCols) === undefined) {
            return true;
          }
          if (s.derived !== undefined && subBlockNeedsSchema(s.derived)) return true;
          if (s.union?.blocks.some(subBlockNeedsSchema) === true) return true;
          if (s.windowed !== undefined && subBlockNeedsSchema(s.windowed.block)) return true;
          if (
            s.recursive !== undefined &&
            (subBlockNeedsSchema(s.recursive.base) || subBlockNeedsSchema(s.recursive.step))
          ) {
            return true;
          }
        }
        return false;
      };
      const exprNeedsSubquerySchema = (expr: Expression): boolean => {
        if (expr.kind === "subquery" || expr.kind === "exists") {
          return subBlockNeedsSchema(expr.block);
        }
        return childExpressions(expr).some(exprNeedsSubquerySchema);
      };
      if (
        parts.select.some((item) => exprNeedsSubquerySchema(item.expression)) ||
        (allGroups &&
          parts.having.some(
            ({ left, right }) => exprNeedsSubquerySchema(left) || exprNeedsSubquerySchema(right),
          ))
      ) {
        return pendingSelectBlock(parts);
      }
    }
    // PostgreSQL analyzes GROUP BY before ORDER BY: an ambiguous unqualified column in
    // GROUPING SETS / ROLLUP / CUBE must raise 42702 before ORDER BY checks raise 42803.
    if (ownership !== undefined && ownership.ambiguous.size > 0) {
      const checkGroupingAmbiguous = (expr: Expression): void => {
        if (expr.kind === "column") {
          const colParts = columnExprParts(expr);
          if (
            colParts !== undefined &&
            colParts.qualifier === undefined &&
            ownership.ambiguous.has(colParts.column)
          ) {
            throw new TypeError(`column reference "${colParts.column}" is ambiguous`);
          }
          return;
        }
        if (expr.kind === "subquery" || expr.kind === "exists") return;
        for (const child of childExpressions(expr)) checkGroupingAmbiguous(child);
      };
      for (const expr of parts.groupingSets.flat()) checkGroupingAmbiguous(expr);
    }
    const universe = new Set<string>();
    for (const expr of parts.groupingSets.flat()) {
      universe.add(encodeQueryIdentity(expr));
      if (ownership !== undefined) {
        universe.add(
          encodeQueryIdentity(normalizeBlockGroupingExpr(expr, ownership, sourceAliases)),
        );
      }
    }
    const checkGroupExpr = (expr: Expression, isTopLevel: boolean): "ok" | "defer" => {
      if (isAggregateCall(expr)) return "ok";
      if (
        universe.has(encodeQueryIdentity(expr)) ||
        (ownership !== undefined &&
          universe.has(
            encodeQueryIdentity(normalizeBlockGroupingExpr(expr, ownership, sourceAliases)),
          ))
      ) {
        return "ok";
      }
      if (expr.kind === "column") {
        if (isResolvedOrderTarget(expr)) return "ok";
        const colParts = columnExprParts(expr);
        if (colParts === undefined) return "ok";
        if (colParts.qualifier === undefined) {
          if (isTopLevel && selectAliases.has(colParts.column)) return "ok";
          const coerced = ownership?.mergedExprOf(colParts.column);
          if (coerced !== undefined) {
            return checkGroupExpr(coerced, false);
          }
          if (ownership !== undefined) {
            if (ownership.ambiguous.has(colParts.column)) {
              throw new TypeError(`column reference "${colParts.column}" is ambiguous`);
            }
            if (ownership.known.has(colParts.column)) {
              throw new TypeError(`Selected column must appear in GROUP BY: ${colParts.column}`);
            }
            if (!ownership.allKnown) return "defer";
            throw new TypeError(`column "${colParts.column}" does not exist`);
          }
          let hasUnknown = false;
          let exists = false;
          for (const source of sources) {
            const cols = sourceEffectiveColumns(source, lookupCols);
            if (cols === undefined) hasUnknown = true;
            else if (
              cols.some(
                (c) => (c.includes(NUL) ? c.slice(0, c.indexOf(NUL)) : c) === colParts.column,
              )
            ) {
              exists = true;
            }
          }
          if (!exists && hasUnknown) return "defer";
          if (!exists) throw new TypeError(`column "${colParts.column}" does not exist`);
          throw new TypeError(`Selected column must appear in GROUP BY: ${colParts.column}`);
        }
        const source = sourceByAlias.get(colParts.qualifier);
        if (source === undefined) return "ok";
        const cols = sourceEffectiveColumns(source, lookupCols);
        if (cols === undefined) return "defer";
        let matchCount = 0;
        for (const col of cols) {
          const sep = col.indexOf(NUL);
          const name = sep > 0 ? col.slice(0, sep) : col;
          if (name === colParts.column) matchCount += 1;
        }
        if (matchCount === 0) {
          throw new TypeError(`column ${colParts.qualifier}.${colParts.column} does not exist`);
        }
        if (matchCount > 1) {
          throw new TypeError(`column reference "${colParts.column}" is ambiguous`);
        }
        throw new TypeError(`Selected column must appear in GROUP BY: ${expr.reference}`);
      }
      if (expr.kind === "subquery" || expr.kind === "exists") return "ok";
      for (const child of childExpressions(expr)) {
        if (checkGroupExpr(child, false) === "defer") return "defer";
      }
      return "ok";
    };
    for (const order of parts.orderBy) {
      if (checkGroupExpr(order.expression, true) === "defer") {
        return pendingSelectBlock(parts);
      }
    }
    if (allGroups) {
      const read = [
        ...parts.select.map((item) => item.expression),
        ...parts.having.flatMap(({ left, right }) => [left, right]),
      ];
      if (read.some((expression) => checkGroupExpr(expression, false) === "defer"))
        return pendingSelectBlock(parts);
      const staged = stageGroupingSets(
        parts,
        parts.groupingSets,
        (expression) => normalizeBlockGroupingExpr(expression, ownership, sourceAliases),
        selectAliases,
        nextSequence,
        columnsOf,
        columnTypeOf,
      );
      return lowerSelectBlock(staged, nextSequence, columnsOf, columnTypeOf);
    }
    return desugarGroupingSets(parts, nextSequence, columnsOf, columnTypeOf);
  }
  if (parts.select.some((item) => containsGrouping(item.expression))) {
    // Only the grouping-sets desugar can answer GROUPING, and it has already run above.
    throw new TypeError("GROUPING requires GROUP BY ROLLUP, CUBE, or GROUPING SETS");
  }
  if (parts.orderBy.some((order) => orderNeedsHiddenColumn(order.expression, parts))) {
    return assembleOrderByExpressionBlock(parts, nextSequence);
  }
  const { sql, base, joins, select, distinct, predicates, having, orderBy, limit, offset } = parts;
  const { limitParameter, offsetParameter } = parts;
  const groupBy = [...parts.groupBy];
  let distinctWildcard = false;
  if (
    distinct &&
    (groupBy.length > 0 ||
      having.length > 0 ||
      select.some((item) => hasAggregate(item.expression) || hasWindow(item.expression)))
  ) {
    // DISTINCT over a grouped, aggregated, or windowed block applies to that block's output:
    // run the block as written inside a derived table and take the distinct rows of it,
    // carrying the ORDER BY and paging outward, which is where they act in PostgreSQL too.
    const inner = assembleBlock({ ...parts, distinct: false, orderBy: [] }, nextSequence);
    delete inner.limit;
    delete inner.offset;
    delete inner.limitParameter;
    delete inner.offsetParameter;
    delete inner.limitWithTies;
    const source = derivedTableSource(inner, mint("distinct"), nextSequence);
    return assembleBlock(
      {
        sql,
        base: source,
        joins: [],
        select: inner.select.map((item) =>
          rowSelectItem(item, {
            expression: { kind: "column", reference: item.alias },
          }),
        ),
        distinct: true,
        predicates: [],
        groupBy: [],
        having: [],
        orderBy: parts.orderBy,
        ...(limit === undefined ? {} : { limit }),
        ...(offset === undefined ? {} : { offset }),
        ...(limitParameter === undefined ? {} : { limitParameter }),
        ...(offsetParameter === undefined ? {} : { offsetParameter }),
        ...(parts.limitWithTies === true ? { limitWithTies: true } : {}),
      },
      nextSequence,
    );
  }
  if (distinct) {
    if (select.some((item) => item.expression.kind === "wildcard")) {
      // The wildcard's columns are unknown until input schemas exist; executor entries
      // expand the flag into a concrete select list plus GROUP BY (expandDistinctWildcard).
      distinctWildcard = true;
    } else {
      // DISTINCT is grouping by every selected expression, so it reuses the grouped executor,
      // its value-carrying spill, and streamed scan inputs unchanged.
      groupBy.push(...select.map((item) => item.expression));
    }
  }
  if (having.length > 0) {
    // HAVING alone makes the block grouped, one group with no GROUP BY (PostgreSQL). The 0.x
    // executors group by a GROUP BY or an aggregate only, so they refuse it.
    const grouped =
      declaredTypesActive() ||
      parts.groupBy.length > 0 ||
      select.some((item) => hasAggregate(item.expression)) ||
      having.some((predicate) => hasAggregate(predicate.left) || hasAggregate(predicate.right));
    if (!grouped) throw new TypeError("HAVING requires GROUP BY or aggregate functions");
    // Whether each HAVING side is grouped is checked with the select list once the catalog
    // is known (validateGrouping): a primary key in GROUP BY makes its row's other columns
    // legal there, which the statement alone cannot tell.
  }
  const clauseExpressions = [
    ...predicates.flatMap((predicate) => [predicate.left, predicate.right]),
    ...groupBy,
    ...having.flatMap((predicate) => [predicate.left, predicate.right]),
    ...orderBy.map((order) => order.expression),
  ];
  if (clauseExpressions.some(containsWindow)) {
    throw misplacedWindow(
      clauseExpressions,
      new TypeError("Window functions are only allowed in the select list"),
    );
  }
  // A DISTINCT aggregate is an aggregate: it belongs where any other one does — anywhere in the
  // select list, including inside arithmetic — and nowhere an aggregate cannot go.
  if (
    predicates.some((predicate) => [predicate.left, predicate.right].some(containsDistinctCount))
  ) {
    throw new TypeError("DISTINCT aggregates are not allowed in WHERE");
  }
  if (groupBy.some(containsDistinctCount)) {
    throw new TypeError("DISTINCT aggregates are not allowed in GROUP BY");
  }
  const tail = {
    orderBy,
    ...(limit === undefined ? {} : { limit }),
    ...(offset === undefined ? {} : { offset }),
    ...(limitParameter === undefined ? {} : { limitParameter }),
    ...(offsetParameter === undefined ? {} : { offsetParameter }),
    ...(parts.limitWithTies === true ? { limitWithTies: true } : {}),
  };
  if (select.some((item) => containsWindow(item.expression))) {
    // Window desugaring moves every operand — a CAST's target type included — into an inner
    // block, where a text rendering can no longer be recognized: mark timestamp text first (0.x).
    activeLegacyAssemblyHooks?.annotateWindowTimestampText([base, ...joins], select);
    return desugarWindows(
      sql,
      base,
      joins,
      select,
      predicates,
      groupBy,
      having,
      tail,
      nextSequence,
    );
  }
  return {
    sql,
    base,
    joins,
    select,
    predicates,
    groupBy,
    having,
    ...(distinctWildcard ? { distinctWildcard: true } : {}),
    ...tail,
  };
}

/**
 * Expands a pending SELECT DISTINCT * against known input columns: the select list becomes
 * every wildcard output (alias-qualified when more than one source contributes), and GROUP BY
 * over those same columns provides the deduplication through the grouped executor. Runs
 * exactly once per execution entry, like MATCH(*) expansion.
 */
function expandDistinctWildcard(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  if (plan.distinctWildcard !== true) return plan;
  const shaped = [plan.base, ...plan.joins].map((source) => ({
    source,
    columns: sourceWildcardColumns(source, columnsOf),
  }));
  const visible = shaped.filter(({ columns }) => (columns?.length ?? 0) > 0);
  const contributed = new Map<string, number>();
  for (const { columns } of visible) {
    for (const name of columns ?? []) contributed.set(name, (contributed.get(name) ?? 0) + 1);
  }
  const select: SelectItem[] = visible.flatMap(({ source, columns }) => {
    if (columns === undefined) {
      throw new TypeError(`SELECT DISTINCT * requires known columns for: ${source.table}`);
    }
    return columns.map((name) => ({
      expression: { kind: "column" as const, reference: `${source.alias}.${name}` },
      alias: (contributed.get(name) ?? 0) > 1 ? `${source.alias}.${name}` : name,
    }));
  });
  const { distinctWildcard, ...rest } = plan;
  void distinctWildcard;
  return { ...rest, select, groupBy: select.map((item) => item.expression) };
}

/**
 * Turns every source carrying a column alias list into a derived projection that renames the
 * table's columns positionally (E051-09). The table's own column order is only known here, so
 * the parser records the names and this pass — one per execution entry — applies them.
 */
/** Whether any block of the plan reads a table accepted by the supplied catalog predicate. */
export function planReadsTable(
  plan: CompiledQuery,
  matches: (name: string) => boolean,
  includeExpressions = true,
): boolean {
  if (
    [plan.base, ...plan.joins].some(
      (source) =>
        source.derived === undefined &&
        (!recordDeclaredTypes || catalogSource(source)) &&
        matches(source.table),
    )
  )
    return true;
  const state = { nested: false };
  forEachNestedBlock(plan, (inner) => {
    if (!state.nested && planReadsTable(inner, matches, includeExpressions)) state.nested = true;
  });
  if (includeExpressions && !state.nested) {
    const visitExpr = (expr: Expression): void => {
      if (state.nested) return;
      if (expr.kind === "subquery" || expr.kind === "exists") {
        if (planReadsTable(expr.block, matches, true)) state.nested = true;
        return;
      }
      forEachChildExpression(expr, visitExpr);
    };
    forEachBlockExpression(plan, visitExpr);
  }
  return state.nested;
}

function catalogSource(source: TableSource): boolean {
  return (
    !source.noFrom &&
    !source.workTable &&
    !source.derived &&
    !source.union &&
    !source.windowed &&
    !source.recursive
  );
}

/** Whether any block of the plan reads a table name the catalog answers with a view. */
export function planReadsViews(
  plan: CompiledQuery,
  isView: (name: string) => boolean,
  includeExpressions = true,
): boolean {
  return planReadsTable(plan, isView, includeExpressions);
}

/**
 * Replaces every reference to a view with the query it stands for, as a derived table under the
 * reference's own alias (F031-02). A view whose body reads another view expands too, up to a
 * depth that stops a cycle from recursing forever — a view cannot be defined in terms of itself,
 * but two views can be redefined into a loop after the fact.
 */
export function expandViewSources(
  plan: CompiledQuery,
  viewFor: (tableName: string) => CompiledQuery | undefined,
  maxDepth = 16,
  expandExpressions = true,
): CompiledQuery {
  const isView = (name: string): boolean => viewFor(name) !== undefined;
  if (!planReadsViews(plan, isView, expandExpressions)) return plan;
  let sequence = 0;
  const nextSequence = (): number => {
    sequence += 1;
    return sequence;
  };
  const expandBlock = (block: CompiledQuery, depth: number): void => {
    if (depth > maxDepth) {
      throw new TypeError("A view cannot be defined in terms of itself");
    }
    for (const source of [block.base, ...block.joins]) {
      if (source.derived !== undefined || source.union !== undefined) continue;
      if (recordDeclaredTypes && !catalogSource(source)) continue;
      const body = viewFor(source.table);
      if (body === undefined) continue;
      const expanded = clonePlanTree(body);
      expandBlock(expanded, depth + 1);
      Object.assign(source, derivedTableSource(expanded, source.alias, nextSequence));
    }
    forEachNestedBlock(block, (inner) => {
      expandBlock(inner, depth);
    });
    if (expandExpressions) {
      const visitExpr = (expr: Expression): void => {
        if (expr.kind === "subquery" || expr.kind === "exists") {
          expandBlock(expr.block, depth);
          return;
        }
        forEachChildExpression(expr, visitExpr);
      };
      forEachBlockExpression(block, visitExpr);
    }
  };
  const resolved = clonePlanRoot(plan);
  expandBlock(resolved, 0);
  return resolved;
}

function knownPlanningBoolean(node: Expression): boolean | null | undefined {
  if (node.kind === "literal") {
    if (node.value === null) return null;
    if (typeof node.value === "boolean") return node.value;
    return undefined;
  }
  if (node.kind === "not") {
    const inner = knownPlanningBoolean(node.operand);
    return inner === undefined || inner === null ? inner : !inner;
  }
  if (node.kind === "logical") {
    const left = knownPlanningBoolean(node.left);
    if (node.operator === "and") {
      if (left === false) return false;
      const right = knownPlanningBoolean(node.right);
      if (right === false) return false;
      if (left === undefined || right === undefined) return undefined;
      return left === true && right === true ? true : null;
    }
    if (left === true) return true;
    const right = knownPlanningBoolean(node.right);
    if (right === true) return true;
    if (left === undefined || right === undefined) return undefined;
    return left === false && right === false ? false : null;
  }
  if (node.kind === "condition") {
    const op = node.operator;
    if (op === "IS TRUE") return knownPlanningBoolean(node.left);
    if (node.left.kind !== "literal") return undefined;
    const lv = node.left.value;
    if (typeof lv === "number" && !Number.isSafeInteger(lv)) return undefined;
    if (op === "IS NULL") return lv === null;
    if (op === "IS NOT NULL") return lv !== null;
    if (node.right.kind !== "literal") return undefined;
    const rv = node.right.value;
    if (typeof rv === "number" && !Number.isSafeInteger(rv)) return undefined;
    if (op === "IS NOT DISTINCT FROM") return lv === rv;
    if (op === "IS DISTINCT FROM") return lv !== rv;
    if (lv === null || rv === null) return null;
    if (
      typeof lv !== typeof rv ||
      (typeof lv !== "number" && typeof lv !== "string" && typeof lv !== "boolean")
    )
      return undefined;
    if (op === "=") return lv === rv;
    if (op === "!=" || op === "<>") return lv !== rv;
    if (op === "<") return lv < rv;
    if (op === "<=") return lv <= rv;
    if (op === ">") return lv > rv;
    if (op === ">=") return lv >= rv;
    return undefined;
  }
  return undefined;
}

/** Admission inspects planned expression subqueries too; it never executes these bodies.
 * A constant CASE/COALESCE arm that planning discards must not contribute a hidden view lock.
 */
export function expandRowLockCteViews(
  plan: CompiledQuery,
  viewFor?: (name: string) => CompiledQuery | undefined,
): RowLocking | undefined {
  let lock: RowLocking | undefined;
  const expression = (node: Expression): void => {
    if (node.kind === "subquery" || node.kind === "exists") block(node.block);
    else if (node.kind === "case") {
      for (const branch of node.branches) {
        expression(branch.when);
        const known = knownPlanningBoolean(branch.when);
        if (known === false || known === null) continue;
        expression(branch.then);
        if (known === true) return;
      }
      if (node.otherwise !== undefined) expression(node.otherwise);
    } else if (node.kind === "call" && node.name === "COALESCE") {
      for (const argument of node.arguments) {
        expression(argument);
        if (argument.kind === "literal" && argument.value !== null) return;
      }
    } else childExpressions(node).forEach(expression);
  };
  const block = (query: CompiledQuery): void => {
    lock = strongestRowLock([lock, query.rowLocking]);
    if (viewFor !== undefined) expandViewSources(query, viewFor, 16, false);
    forEachNestedBlock(query, block);
    forEachBlockExpression(query, expression);
  };
  block(plan);
  return lock;
}

export function planHasSourceColumnAliases(plan: CompiledQuery): boolean {
  if ([plan.base, ...plan.joins].some((source) => source.columnAliases !== undefined)) return true;
  let nested = false;
  const visit = (inner: CompiledQuery): void => {
    nested ||= planHasSourceColumnAliases(inner);
  };
  forEachNestedBlock(plan, visit);
  if (recordDeclaredTypes) forEachSubqueryBlock(plan, visit);
  return nested;
}

/** The subqueries in the block's own expressions, not those inside them. */
function forEachSubqueryBlock(block: CompiledQuery, visit: (inner: CompiledQuery) => void): void {
  const search = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") visit(expression.block);
    else forEachChildExpression(expression, search);
  };
  forEachBlockExpression(block, search);
}

/**
 * FETCH FIRST n ROWS WITH TIES (F866). The plan runs without its limit — a limit pushed into a
 * scan cannot know whether the next row ties — and the ordered result is trimmed here: rows up
 * to the limit, plus every following row equal to the last one on all ORDER BY columns.
 */
function withTiesPlan(plan: CompiledQuery): {
  plan: CompiledQuery;
  trim: (result: QueryResult) => QueryResult;
} {
  // Ordering by an expression or an unselected column wraps the real block in a projection that
  // hides the sort column. The tie test needs that column, so the inner block runs and the
  // projection is applied after trimming instead of before.
  const wrapper = transparentProjectionSource(plan);
  if (wrapper?.inner.limitWithTies === true) {
    const inner = withTiesPlan(wrapper.inner);
    return {
      plan: inner.plan,
      trim: (result) => projectResultColumns(inner.trim(result), wrapper.aliases),
    };
  }
  const limit = plan.limit;
  if (plan.limitWithTies !== true || limit === undefined) return { plan, trim: (result) => result };
  if (plan.orderBy.length === 0) throw new TypeError("FETCH ... WITH TIES requires ORDER BY");
  const sources = [plan.base, ...plan.joins].flatMap((source) => {
    const columns = source.derived?.select
      .map((item) => item.alias)
      .filter((name) => !isMinted(name));
    return columns?.length === 0 ? [] : [{ alias: source.alias, columns: columns ?? [] }];
  });
  // orderOutputName throws when a sort key has no output column, which is the same failure the
  // executors report; nothing here has to re-check it.
  const keys = plan.orderBy.map(({ expression }) =>
    orderOutputName(expression, plan.select, sources),
  );
  const unlimited = { ...plan };
  delete unlimited.limit;
  delete unlimited.limitWithTies;
  return {
    plan: unlimited,
    trim: (result) => {
      if (result.rows.length <= limit) return result;
      const last = result.rows[limit - 1];
      let end = limit;
      while (
        end < result.rows.length &&
        keys.every((key) => comparable(result.rows[end]?.[key]) === comparable(last?.[key]))
      ) {
        end += 1;
      }
      return { ...result, rows: result.rows.slice(0, end) };
    },
  };
}

/**
 * The output columns one source contributes to a wildcard, in declaration order: a derived
 * table's own aliases, a set operation's first member's, and otherwise the input table's.
 */
function sourceWildcardColumns(
  source: TableSource,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  // A column list that waits for the select list of its query to be known.
  const listed = source.derived?.pendingOutputAliases;
  if (listed !== undefined) return listed.columns;
  if (
    source.derived?.base.union !== undefined &&
    source.derived.select[0]?.expression.kind === "wildcard"
  ) {
    const firstSelect = source.derived.base.union.blocks[0]?.select;
    if (
      firstSelect === undefined ||
      firstSelect.some((item) => item.expression.kind === "wildcard")
    )
      return undefined;
    return firstSelect.map((item) => item.alias).filter((name) => !isMinted(name));
  }
  if (source.derived !== undefined) {
    if (source.derived.select.some((item) => item.expression.kind === "wildcard")) return undefined;
    return source.derived.select.map((item) => item.alias).filter((name) => !isMinted(name));
  }
  if (source.union !== undefined) {
    const firstSelect = source.union.blocks[0]?.select;
    if (
      firstSelect === undefined ||
      firstSelect.some((item) => item.expression.kind === "wildcard")
    )
      return undefined;
    return firstSelect.map((item) => item.alias).filter((name) => !isMinted(name));
  }
  if (source.windowed !== undefined) {
    if (source.windowed.block.select.some((item) => item.expression.kind === "wildcard"))
      return undefined;
    return [
      ...source.windowed.block.select.map((item) => item.alias),
      ...source.windowed.windows.map((window) => window.alias),
    ].filter((name) => !isMinted(name));
  }
  if (source.recursive !== undefined) {
    return recursiveColumns(source.recursive);
  }
  if (source.workTable === true) return source.workColumns;
  return columnsOf(source.table)?.filter((name) => !isMinted(name));
}

/** A recursive CTE's column names: its non-recursive term's, once that has no wildcard left. */
function recursiveColumns(recursive: RecursiveCte): string[] | undefined {
  const select = setOutputSelect(recursive.base);
  if (select.some((item) => item.expression.kind === "wildcard")) return undefined;
  return select.map((item) => item.alias).filter((name) => !isMinted(name));
}

/** Gives the recursive term's references to the work table the CTE's column names (next/). */
function nameRecursiveColumns(recursive: RecursiveCte): void {
  const columns = recursiveColumns(recursive);
  if (columns === undefined) return;
  const visit = (block: CompiledQuery): void => {
    for (const source of [block.base, ...block.joins])
      if (source.workTable === true && source.table === recursive.reference) {
        const own = source.workColumns ?? [];
        source.workColumns = [...own, ...columns.slice(own.length)];
      }
    forEachNestedBlock(block, visit);
  };
  visit(recursive.step);
}

/** A rewritten projection keeps declaration labels independently of its expression ids. */
function rowSelectItem(
  item: SelectItem,
  changes: Partial<SelectItem>,
  renamed?: string,
): SelectItem {
  const mapped = { ...item, ...changes };
  if (renamed === undefined) {
    if (anonymousExpressionItems.has(item)) anonymousExpressionItems.add(mapped);
    const originalAlias = orderVisibleAliases.get(item);
    if (originalAlias !== undefined) orderVisibleAliases.set(mapped, originalAlias);
  }
  if (!recordDeclaredTypes) return mapped;
  const name = renamed ?? rowOutputName(item) ?? rowOutputName(item.expression);
  if (name !== undefined) {
    rememberRowOutputName(mapped, name);
    rememberRowOutputName(mapped.expression, name);
  }
  return mapped;
}
/** Record labels never inherit result-object collision suffixes. */
function sourceRowOutputNames(
  source: TableSource,
  columnsOf: (table: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  const listed = source.columnAliases ?? source.derived?.pendingOutputAliases?.columns;
  if (listed !== undefined) return listed;
  const unionProjection =
    source.derived?.base.union !== undefined &&
    source.derived.select[0]?.expression.kind === "wildcard";
  const block = unionProjection
    ? source.derived?.base.union?.blocks[0]
    : (source.derived ??
      source.union?.blocks[0] ??
      source.windowed?.block ??
      source.recursive?.base);
  if (block === undefined) return sourceWildcardColumns(source, columnsOf);
  const names = block.select
    .filter((item) => !isMinted(item.alias))
    .map((item) => rowOutputName(item) ?? rowOutputName(item.expression) ?? item.alias);
  return source.windowed === undefined
    ? names
    : [...names, ...source.windowed.windows.map((item) => item.alias)];
}
function rowWildcardItem(
  source: TableSource,
  name: string,
  ordinal: number,
  alias: string,
  columnsOf: (table: string) => readonly string[] | undefined,
): SelectItem {
  const expression: Expression = { kind: "column", reference: `${source.alias}.${name}` };
  if (recordDeclaredTypes) {
    rememberRowOutputName(expression, sourceRowOutputNames(source, columnsOf)?.[ordinal] ?? name);
    rememberRowField(expression, source.alias, ordinal);
  }
  const item = { expression, alias };
  if (recordDeclaredTypes) rememberRowOutputName(item, rowOutputName(expression) ?? alias);
  if (source.columnAliases === undefined && source.derived?.pendingOutputAliases === undefined) {
    const srcSelect =
      source.union !== undefined
        ? setOutputSelect(source.union.blocks[0])
        : source.derived !== undefined
          ? setOutputSelect(source.derived)
          : source.windowed?.block.select;
    const srcVisible = srcSelect?.filter((entry) => !isMinted(entry.alias));
    const srcItem = srcVisible?.[ordinal];
    if (srcItem !== undefined && anonymousExpressionItems.has(srcItem)) {
      anonymousExpressionItems.add(item);
    }
  }
  return item;
}

/** Whether any block still needs source schemas before its SELECT shape can be lowered. */
export function planHasPendingSelectShapes(plan: CompiledQuery): boolean {
  if (
    plan.pendingSelectShape !== undefined ||
    plan.pendingOutputAliases !== undefined ||
    plan.pendingSetOrder === true
  ) {
    return true;
  }
  let pending = false;
  forEachNestedBlock(plan, (nested) => {
    pending ||= planHasPendingSelectShapes(nested);
  });
  const inspect = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      pending ||= planHasPendingSelectShapes(expression.block);
      return;
    }
    childExpressions(expression).forEach(inspect);
  };
  forEachBlockExpression(plan, inspect);
  return pending;
}

/**
 * Expands schema-dependent SELECT wildcards, then sends the now-concrete block through the same
 * lowering used by ordinary named select lists. This is the single boundary at which wildcard
 * width becomes plan shape: DISTINCT, windows, ORDER BY expressions/ordinals, set operations,
 * CTE/derived column lists, grouping sets, and FULL JOIN therefore cannot disagree about it.
 */
export function bindPendingSelectShapes(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  return withLegacyAssemblyHooks(legacyAssemblyHooks(), () =>
    bindPendingSelectShapesInternal(plan, columnsOf, optimizePlan),
  );
}

/** Native 1.0 wildcard-binding entry (uses `optimizeNativePlan` to avoid 0.x constant folding). */
export function bindNativePendingSelectShapes(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
  options?: OptimizeOptions,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  return withLegacyAssemblyHooks(undefined, () =>
    bindPendingSelectShapesInternal(
      plan,
      columnsOf,
      (next) => optimizeNativePlan(next, options),
      columnTypeOf,
    ),
  );
}

function bindPendingSelectShapesInternal(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
  optimize: (plan: CompiledQuery) => CompiledQuery,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  if (!planHasPendingSelectShapes(plan)) return plan;
  const bound = clonePlanRoot(plan);
  const diagnostic = needsTypeAnalysis(bound);
  const preserveUnoptimizedShape = bound.preserveUnoptimizedShape === true;
  delete bound.preserveUnoptimizedShape;
  let sequence = 0;
  const scanSequence = (block: CompiledQuery): void => {
    for (const source of [block.base, ...block.joins]) {
      const match = /\((?:derived|window|union) (\d+)\)/.exec(source.table);
      if (match?.[1] !== undefined) sequence = Math.max(sequence, Number(match[1]));
    }
    forEachNestedBlock(block, scanSequence);
  };
  scanSequence(bound);
  const nextSequence = (): number => {
    sequence += 1;
    return sequence;
  };

  // One expression can stand in two slots of a block: SELECT DISTINCT groups by the objects of its
  // select list. It is bound once, for every slot. Bound for each, its subqueries would come out
  // as two blocks over the same joins, and a rewrite of either would add its joins to both.
  const boundExpressions = new Map<Expression, Expression>();
  const bindExpressionBlocks = (expression: Expression): Expression => {
    const known = boundExpressions.get(expression);
    if (known !== undefined) return known;
    const result =
      expression.kind === "subquery" || expression.kind === "exists"
        ? { ...expression, block: bindBlock(expression.block) }
        : expression.kind === "window"
          ? mapWindowExpression(expression, bindExpressionBlocks)
          : mapChildExpressions(expression, bindExpressionBlocks);
    if (result !== expression) boundExpressions.set(expression, result);
    return result;
  };

  const bindSource = (source: TableSource): void => {
    if (source.derived !== undefined) source.derived = bindBlock(source.derived);
    if (source.union !== undefined) {
      source.union.blocks = source.union.blocks.map(bindBlock);
    }
    if (source.windowed !== undefined) {
      source.windowed.block = bindBlock(source.windowed.block);
    }
    if (source.recursive !== undefined) {
      source.recursive.base = bindBlock(source.recursive.base);
      nameRecursiveColumns(source.recursive);
      source.recursive.step = bindBlock(source.recursive.step);
    }
  };

  const expandedSelect = (block: CompiledQuery): SelectItem[] => {
    const sources = [block.base, ...block.joins];
    const shaped = sources.map((source) => ({
      source,
      columns: source.columnAliases ?? sourceWildcardColumns(source, columnsOf),
    }));
    const unknown = shaped.find(({ columns }) => columns === undefined);
    if (unknown !== undefined) {
      if (diagnostic) return block.select;
      throw new TypeError(`SELECT * requires known columns for: ${unknown.source.table}`);
    }
    // Missing wildcard sources are binding errors. Let WITH and FROM bind before reporting them.
    if (
      diagnostic &&
      block.select.some(({ expression }) => {
        if (expression.kind !== "wildcard" || expression.table === undefined) return false;
        return !sources.some(({ alias }) => alias === expression.table);
      })
    )
      return block.select;
    const merged = mergedWildcardColumns(
      block,
      (source) => source.columnAliases ?? sourceWildcardColumns(source, columnsOf),
      columnsOf,
      columnTypeOf,
    );
    if (merged !== undefined) return mergedWildcardSelect(block, merged, shaped, columnsOf);
    // Wildcard outputs keep their bare column names, as PostgreSQL returns them; only a name
    // that two sources both contribute (`SELECT *` over a join on `id`) is alias-qualified, since
    // a result row cannot carry two columns named `id`.
    const contributed = new Map<string, number>();
    for (const item of block.select) {
      if (item.expression.kind !== "wildcard") continue;
      const table = item.expression.table;
      for (const { source, columns } of shaped) {
        if (table !== undefined && source.alias !== table) continue;
        for (const name of columns ?? []) contributed.set(name, (contributed.get(name) ?? 0) + 1);
      }
    }
    const items = block.select.flatMap((item): SelectItem[] => {
      if (item.expression.kind !== "wildcard") return [item];
      const table = item.expression.table;
      const selected =
        table === undefined ? shaped : shaped.filter(({ source }) => source.alias === table);
      if (table !== undefined && selected.length === 0) {
        throw new TypeError(`Unknown table for ${table}.*: ${table}`);
      }
      return selected.flatMap(({ source, columns }) =>
        (columns ?? []).map((name, ordinal) =>
          rowWildcardItem(
            source,
            name,
            ordinal,
            (contributed.get(name) ?? 0) > 1 ? qualifiedOutput(source.alias, name) : name,
            columnsOf,
          ),
        ),
      );
    });
    numberRepeatedOutputs(items);
    return items;
  };

  const carryPlanFlags = (from: CompiledQuery, to: CompiledQuery): void => {
    if (recordDeclaredTypes) copyCatalogDeclarations(from, to);
    copyLateralColumnAliases(from, to);
    for (const key of [
      "parameterCount",
      "usesStatementDatetime",
      "usesSequenceCalls",
      "usesVolatileFunctions",
      "rowLocking",
      "rowLockingCtes",
    ] as const) {
      const value = from[key];
      if (value !== undefined) Object.assign(to, { [key]: value });
    }
  };

  function bindBlock(block: CompiledQuery): CompiledQuery {
    for (const source of [block.base, ...block.joins]) bindSource(source);
    mapBlockExpressions(block, bindExpressionBlocks);

    let lowered = block;
    const pending = block.pendingSelectShape;
    if (pending !== undefined) {
      const { pendingSelectShape, pendingOutputAliases, distinctWildcard, ...rest } = block;
      void pendingSelectShape;
      void pendingOutputAliases;
      void distinctWildcard;
      lowered = lowerSelectBlock(
        {
          sql: rest.sql,
          base: rest.base,
          joins: rest.joins,
          select: expandedSelect(block),
          distinct: pending.distinct,
          predicates: rest.predicates,
          groupBy: rest.groupBy,
          having: rest.having,
          orderBy: rest.orderBy,
          ...(rest.limit === undefined ? {} : { limit: rest.limit }),
          ...(rest.offset === undefined ? {} : { offset: rest.offset }),
          ...(rest.limitParameter === undefined ? {} : { limitParameter: rest.limitParameter }),
          ...(rest.offsetParameter === undefined ? {} : { offsetParameter: rest.offsetParameter }),
          ...(rest.limitWithTies === true ? { limitWithTies: true } : {}),
          ...(pending.groupingSets === undefined ? {} : { groupingSets: pending.groupingSets }),
        },
        nextSequence,
        columnsOf,
        columnTypeOf,
      );
      carryPlanFlags(block, lowered);
    }

    if (lowered.pendingSetOrder === true) {
      lowered.orderBy = resolveOrderByOrdinals(
        lowered.orderBy,
        setOutputSelect(lowered.base.union?.blocks[0]),
      );
      delete lowered.pendingSetOrder;
    }
    const aliases = block.pendingOutputAliases;
    if (aliases !== undefined) {
      renameBlockOutputs(lowered, aliases.columns, aliases.sourceName);
      delete lowered.pendingOutputAliases;
    }
    return lowered;
  }

  const lowered = bindBlock(bound);
  return preserveUnoptimizedShape ? lowered : optimize(lowered);
}

/** Whether any block of the plan still carries an unresolved NATURAL join marker. */
export function planHasNaturalJoins(plan: CompiledQuery): boolean {
  if (plan.joins.some((join) => join.natural === true)) return true;
  let nested = false;
  forEachNestedBlock(plan, (inner) => {
    nested ||= planHasNaturalJoins(inner);
  });
  const inspect = (expression: Expression): void => {
    if (nested) return;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      nested = planHasNaturalJoins(expression.block);
      return;
    }
    childExpressions(expression).forEach(inspect);
  };
  forEachBlockExpression(plan, inspect);
  return nested;
}

/**
 * Resolves NATURAL joins into ordinary equality conditions (F401-01): the join columns are the
 * names the new source shares with the sources already joined, compared in the order they are
 * declared. A pair with no shared column is a cross join, which is what the standard says.
 */
export function expandNaturalJoins(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  if (!planHasNaturalJoins(plan)) return plan;
  const expandBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, expandBlock);
    const expandNested = (expression: Expression): void => {
      if (expression.kind === "subquery" || expression.kind === "exists") {
        expandBlock(expression.block);
        return;
      }
      childExpressions(expression).forEach(expandNested);
    };
    forEachBlockExpression(block, expandNested);
    const sources = [block.base, ...block.joins];
    block.joins.forEach((join, index) => {
      if (join.natural !== true) return;
      const columnsFor = (source: TableSource): readonly string[] => {
        const own = sourceWildcardColumns(source, columnsOf);
        if (own === undefined)
          throw new TypeError(`A NATURAL join needs known columns for: ${source.table}`);
        return own;
      };
      // One prefix per NATURAL join: quadratic in the join count, so metered first.
      if (copyMeterActive()) chargeSlotArrays([index + 1]);
      const leftAliases = joinLeftAliasesOf(join);
      const preceding =
        leftAliases === undefined
          ? sources.slice(0, index + 1)
          : sources.slice(0, index + 1).filter((source) => leftAliases.includes(source.alias));
      const shared: Array<{ left: string; name: string }> = [];
      for (const name of columnsFor(join)) {
        const owner = preceding.find((source) => columnsFor(source).includes(name));
        if (owner !== undefined) shared.push({ left: owner.alias, name });
      }
      markMergedJoinColumns(
        join,
        shared.map(({ name }) => name),
      );
      delete join.natural;
      if (shared.length === 0) {
        // No shared column: the standard's degenerate natural join is a cross join.
        join.left = { kind: "literal", value: 1 };
        join.right = { kind: "literal", value: 1 };
        return;
      }
      const conditions = shared.map<Expression>(({ left, name }) => ({
        kind: "condition",
        operator: "=",
        left: qualifiedColumnExpr(left, name),
        right: qualifiedColumnExpr(join.alias, name),
      }));
      const [first] = conditions;
      if (conditions.length === 1 && first?.kind === "condition") {
        join.left = first.left;
        join.right = first.right;
        return;
      }
      join.on = conditions.reduce((accumulated, condition) => ({
        kind: "logical",
        operator: "and",
        left: accumulated,
        right: condition,
      }));
    });
  };
  const expanded = clonePlanRoot(plan);
  expandBlock(expanded);
  return expanded;
}

type ColumnsOf = (tableName: string) => readonly string[] | undefined;

/** The column list as it was written, by the whole list that `completeColumnLists` made of it. */
const writtenColumnLists = new WeakMap<readonly string[], readonly string[]>();

/**
 * A column list may name only the first columns: the others keep their own names. Every pass after
 * this one reads a list with a name for each column. The table may have other columns by the time
 * the statement is prepared again, so what was written is remembered.
 */
export function completeColumnLists(
  plan: Pick<CompiledQuery, "base" | "joins"> & Partial<CompiledQuery>,
  columnsOf: ColumnsOf,
  outputsOf: (block: CompiledQuery, columnsOf: ColumnsOf) => readonly string[] | undefined,
): void {
  const complete = (list: readonly string[], columns: readonly string[] | undefined): string[] => {
    const written = writtenColumnLists.get(list) ?? list;
    const whole = [...written, ...(columns ?? []).slice(written.length)];
    if (whole.length > written.length) writtenColumnLists.set(whole, written);
    return whole;
  };
  for (const source of [plan.base, ...plan.joins]) {
    if (source.columnAliases === undefined) continue;
    const body = source.recursive?.base;
    const columns = body === undefined ? undefined : outputsOf(body, columnsOf);
    source.columnAliases = complete(
      source.columnAliases,
      columns ?? sourceWildcardColumns(source, columnsOf),
    );
  }
  const visit = (inner: CompiledQuery): void => {
    completeColumnLists(inner, columnsOf, outputsOf);
  };
  if (plan.select === undefined) return;
  const pending = plan.pendingOutputAliases;
  if (pending !== undefined) {
    const { pendingOutputAliases, ...block } = plan as CompiledQuery;
    void pendingOutputAliases;
    pending.columns = complete(pending.columns, outputsOf(block, columnsOf));
  }
  forEachNestedBlock(plan as CompiledQuery, visit);
  forEachSubqueryBlock(plan as CompiledQuery, visit);
}

export function expandSourceColumnAliases(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  if (!planHasSourceColumnAliases(plan)) return plan;
  let sequence = 0;
  const nextSequence = (): number => {
    sequence += 1;
    return sequence;
  };
  const rename = (source: TableSource): void => {
    const names = source.columnAliases;
    if (names === undefined) return;
    // A view has already become a derived source by now, and it answers with its own output
    // names rather than a catalog entry — which is what sourceWildcardColumns knows.
    const columns = sourceWildcardColumns(source, columnsOf);
    if (columns === undefined || columns.length === 0) {
      throw new TypeError(`A column alias list requires known columns for: ${source.table}`);
    }
    if (columns.length !== names.length) {
      throw new TypeError(
        `table "${source.alias}" has ${String(columns.length)} columns available but ${String(names.length)} columns specified`,
      );
    }
    // The projection reads from the source exactly as it stands — which for an expanded view is
    // a derived block, not a table name — so the rename wraps it rather than replacing it.
    const inner: TableSource = clonePlanTree(source);
    delete inner.columnAliases;
    // The conditions of the joins beside `source` are recorded on it, and stay there.
    recordedJoinScopesByOwner.delete(inner);
    const projection: CompiledQuery = {
      sql: "(column aliases)",
      base: inner,
      joins: [],
      select: names.map((name, index) => {
        const col = columns[index] ?? name;
        const expression: Expression = { kind: "column", reference: col };
        if (col.includes(".")) rememberIdentifierSource(expression, [col], [true]);
        return { expression, alias: name };
      }),
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    const wrapper = derivedTableSource(projection, source.alias, nextSequence);
    delete source.columnAliases;
    delete source.union;
    delete source.recursive;
    delete source.windowed;
    source.table = wrapper.table;
    source.derived = projection;
  };
  const renameBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, renameBlock);
    if (recordDeclaredTypes) forEachSubqueryBlock(block, renameBlock);
    for (const source of [block.base, ...block.joins]) rename(source);
  };
  const expanded = clonePlanRoot(plan);
  renameBlock(expanded);
  return expanded;
}

/**
 * Expands `alias.*` select items into that source's columns (E051-07), at every nesting depth.
 * Output names follow the same rule as a bare `*`: the column's own name when the block reads
 * one source, and `alias.column` when it reads several, so two sources cannot collide.
 * Runs once per execution entry, like MATCH(*) and DISTINCT * expansion.
 */
function expandQualifiedWildcards(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): CompiledQuery {
  const qualified = (block: CompiledQuery): boolean => {
    if (block.select.some((item) => item.expression.kind === "wildcard" && item.expression.table))
      return true;
    let nested = false;
    forEachNestedBlock(block, (inner) => {
      nested ||= qualified(inner);
    });
    return nested;
  };
  if (!qualified(plan)) return plan;
  const expandBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, expandBlock);
    const sources = [block.base, ...block.joins];
    const multiple =
      sources.filter((source) => (sourceWildcardColumns(source, columnsOf)?.length ?? 0) > 0)
        .length > 1;
    block.select = block.select.flatMap((item) => {
      if (item.expression.kind !== "wildcard" || item.expression.table === undefined) return [item];
      const table = item.expression.table;
      const source = sources.find((candidate) => candidate.alias === table);
      if (source === undefined) throw new TypeError(`Unknown table for ${table}.*: ${table}`);
      const columns = sourceWildcardColumns(source, columnsOf);
      if (columns === undefined || columns.length === 0) {
        throw new TypeError(`${table}.* requires known columns for: ${source.table}`);
      }
      return columns.map((name, ordinal) => {
        const output = multiple ? `${source.alias}.${name}` : name;
        // Keep the source-qualified input reference even though one source exposes a bare output
        // name. ORDER BY can legally spell either form (`id` or `orders.id`), and the latter must
        // still match this select item after the wildcard has expanded.
        return rowWildcardItem(source, name, ordinal, output, columnsOf);
      });
    });
    numberRepeatedOutputs(block.select);
  };
  const expanded = clonePlanRoot(plan);
  expandBlock(expanded);
  return expanded;
}

/**
 * The select list of a block whose joins merge columns: an unqualified `*` is the merged column
 * list, `alias.*` that source's own columns. A name more than one item contributes is
 * alias-qualified, the rule a plain `*` over a join follows.
 */
function mergedWildcardSelect(
  block: CompiledQuery,
  merged: ReadonlyArray<{
    name: string;
    reference: string;
    qualifier?: string;
    expr?: Expression;
  }>,
  shaped: ReadonlyArray<{ source: TableSource; columns: readonly string[] | undefined }>,
  columnsOf: (tableName: string) => readonly string[] | undefined,
): SelectItem[] {
  // The label is the source's own output name, as `rowWildcardItem` gives it: a derived source's
  // column may be keyed `c<NUL>2` or `a<NUL>x` while its label is `c` or `a`.
  const labelOf = (qualifier: string | undefined, name: string): string => {
    const found = shaped.find(({ source }) => source.alias === qualifier);
    if (found === undefined) return name;
    const ordinal = (found.columns ?? []).indexOf(name);
    return sourceRowOutputNames(found.source, columnsOf)?.[ordinal] ?? name;
  };
  const expanded = block.select.map((item) => {
    if (item.expression.kind !== "wildcard") return [{ item }];
    const table = item.expression.table;
    if (table === undefined) return merged.map((column) => ({ column }));
    const selected = shaped.filter(({ source }) => source.alias === table);
    if (selected.length === 0) throw new TypeError(`Unknown table for ${table}.*: ${table}`);
    return selected.flatMap(({ source, columns }) =>
      (columns ?? []).map((name) => ({
        column: {
          name,
          reference: `${source.alias}.${name}`,
          qualifier: source.alias,
          ...(recordDeclaredTypes ? { expr: qualifiedColumnExpr(source.alias, name) } : {}),
        },
      })),
    );
  });
  const contributed = new Map<string, number>();
  for (const entry of expanded.flat()) {
    if ("column" in entry) {
      contributed.set(entry.column.name, (contributed.get(entry.column.name) ?? 0) + 1);
    }
  }
  const items = expanded.flat().map((entry): SelectItem => {
    if ("item" in entry) return entry.item;
    const { name, reference, qualifier } = entry.column;
    const expr = "expr" in entry.column ? entry.column.expr : undefined;
    const item: SelectItem = {
      expression:
        recordDeclaredTypes && expr !== undefined
          ? copyLowered(expr)
          : { kind: "column", reference },
      alias:
        (contributed.get(name) ?? 0) > 1
          ? qualifier === undefined
            ? reference
            : qualifiedOutput(qualifier, name)
          : name,
    };
    if (recordDeclaredTypes) rememberRowOutputName(item, labelOf(qualifier, name));
    return item;
  });
  numberRepeatedOutputs(items);
  return items;
}

/**
 * The select list naming a set-operation member's output columns. A member that is itself a
 * compound (a leading INTERSECT chain, or a parenthesized set operation) selects `*` over its
 * own members, and its columns are its first member's, recursively (PostgreSQL: a compound's
 * output columns are its first leaf query's).
 */
function setOutputSelect(block: CompiledQuery | undefined): readonly SelectItem[] {
  let member = block;
  while (
    member?.base.union !== undefined &&
    member.select.length === 1 &&
    member.select[0]?.expression.kind === "wildcard"
  )
    member = member.base.union.blocks[0];
  return member?.select ?? [];
}

/** A longer VALUES stays rows to join: it is hashed once, however many there are. */
const MAX_CONSTANT_VALUES = 64;

/**
 * The items of the list that `VALUES (1), (2)` is to IN: a list of constants can use an index.
 * Only where a list types its items as the column of VALUES does: integers, or casts to one type.
 */
function constantValues({ base, ...block }: CompiledQuery): Expression[] | undefined {
  if (!recordDeclaredTypes || (base.union !== undefined && base.union.values !== true))
    return undefined;
  const members = base.union === undefined ? [{ base, ...block }] : base.union.blocks;
  if (
    members.length > MAX_CONSTANT_VALUES ||
    [block, ...members].some(
      (part) =>
        part.joins.length + part.predicates.length + part.groupBy.length + part.having.length > 0 ||
        part.orderBy.length > 0 ||
        part.select.length !== 1 ||
        part.limit !== undefined ||
        part.offset !== undefined ||
        part.limitParameter !== undefined ||
        part.offsetParameter !== undefined,
    ) ||
    !members.every((member) => isNoFromSource(member.base)) ||
    (base.union !== undefined && block.select[0]?.expression.kind !== "wildcard")
  )
    return undefined;
  const items = members.flatMap(({ select }) => select.map(({ expression }) => expression));
  const targets = new Set(items.map(constantType));
  return targets.size === 1 && !targets.has(undefined) ? items : undefined;
}

/** What tells the type of an integer or of the cast of a constant; undefined for the rest. */
function constantType(item: Expression): string | undefined {
  // `-1` is read as `-1 * 1`.
  if (item.kind === "binary" && item.operator === "*" && item.left.kind === "literal")
    return item.left.value === -1 && isPlainInteger(item.right) ? "integer" : undefined;
  if (isPlainInteger(item)) return "integer";
  if (item.kind !== "call" || item.name !== "CAST") return undefined;
  const [value, target] = item.arguments;
  const constant = value?.kind === "literal" || value?.kind === "parameter";
  return constant ? JSON.stringify(target) : undefined;
}

const isPlainInteger = (item: Expression): boolean =>
  item.kind === "literal" && Number.isSafeInteger(item.value) && item.decimal !== true;

/** The terms of one level of operators from which an expression is not a left-deep tree (next/). */
const FLAT_CHAIN_TERMS = 64;

/**
 * `terms` joined by AND or OR. Many terms make a balanced tree: every pass over an expression takes
 * a stack frame for each level of it.
 */
export function joinConditions(operator: "and" | "or", terms: readonly Expression[]): Expression {
  const [first, ...rest] = terms;
  if (first === undefined) return { kind: "literal", value: operator === "and" };
  if (!recordDeclaredTypes || terms.length <= FLAT_CHAIN_TERMS)
    return rest.reduce((left, right) => ({ kind: "logical", operator, left, right }), first);
  const joined = (start: number, end: number): Expression => {
    const middle = (start + end + 1) >> 1;
    return end === start + 1
      ? (terms[start] ?? first)
      : { kind: "logical", operator, left: joined(start, middle), right: joined(middle, end) };
  };
  return joined(0, terms.length);
}

/**
 * A long chain of arithmetic or `||` as one flat call: its first operand, then each operator (a
 * text literal) and its right operand, applied from left to right (next/ only).
 */
export const OPERATOR_CHAIN = "MINNOW_OPERATOR_CHAIN";

/** A number as DOUBLE PRECISION, and any other value as it is (engine/float-keys.ts; next/ only). */
export const FLOAT_KEY = "MINNOW_FLOAT_KEY";

type CallExpression = Extract<Expression, { kind: "call" }>;

const asOperatorChain = (expression: Expression): CallExpression | undefined =>
  expression.kind === "call" && expression.name === OPERATOR_CHAIN ? expression : undefined;

/** The left spine of `last`, `steps` operators long, as an `OPERATOR_CHAIN`. */
function operatorChain(last: Expression, steps: number): CallExpression {
  const reversed: Expression[] = [];
  let left = last;
  for (let step = 0; step < steps && left.kind === "binary"; step += 1) {
    reversed.push(left.right, { kind: "literal", value: left.operator });
    left = left.left;
  }
  return { kind: "call", name: OPERATOR_CHAIN, arguments: [left, ...reversed.reverse()] };
}

/** The words that start a query, beside VALUES and TABLE, which are names elsewhere. */
const queryWords: ReadonlySet<string> = new Set(["SELECT", "WITH"]);
/** The clauses that close a query expression. */
const queryTailWords: ReadonlySet<string> = new Set(["ORDER", "LIMIT", "OFFSET", "FETCH", "FOR"]);
/** What may follow a parenthesized query that is the first member of a larger one. */
const afterQueryMember: ReadonlySet<string> = new Set([
  "UNION",
  "INTERSECT",
  "EXCEPT",
  ...queryTailWords,
]);

/** The output column of the query of an `ARRAY(query)`. */
const ARRAY_SUBQUERY = "array subquery";
const ARRAY_SUBQUERY_SQL = "(array subquery)";

/**
 * `ARRAY(query)` collects the query's one column in the query's order. No rows make an empty
 * array, where ARRAY_AGG returns NULL.
 */
function arraySubquery(query: CompiledQuery, sequence: number): Expression {
  const source = mint("array subquery", sequence);
  renameBlockOutputs(query, ["value"], ARRAY_SUBQUERY);
  const collected: Expression = {
    kind: "call",
    name: "MINNOW_ARRAY_FROM_JSON",
    arguments: [
      {
        kind: "call",
        name: "JSON_ARRAYAGG",
        arguments: [
          {
            kind: "call",
            name: "MINNOW_ARRAY_ELEMENT",
            arguments: [{ kind: "column", reference: `${source}.value` }],
          },
        ],
      },
    ],
  };
  const block: CompiledQuery = {
    sql: ARRAY_SUBQUERY_SQL,
    base: { table: source, alias: source, derived: query },
    joins: [],
    select: [{ expression: collected, alias: "array" }],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
  return {
    kind: "call",
    name: "COALESCE",
    arguments: [
      { kind: "subquery", block },
      { kind: "literal", value: "{}" },
    ],
  };
}

/** What `renameBlockOutputs` names in the query of `SET (a, b) = (query)`. */
const ROW_ASSIGNMENT = "row assignment";

/** `SET (a, b) = (query)`: each column takes its value from the query's one row. */
function rowAssignments(
  columns: readonly string[],
  query: CompiledQuery,
  sequence: () => number,
): Array<{ column: string; expression: Expression }> {
  if (blockHasVolatileOrSequenceCall(query))
    throw new TypeError(
      "UPDATE SET (columns) = (SELECT …) with a volatile or sequence function is not supported",
    );
  renameBlockOutputs(
    query,
    columns.map((_, index) => `value${String(index + 1)}`),
    ROW_ASSIGNMENT,
  );
  return columns.map((column, index) => {
    const source = mint("row assignment", sequence());
    const block: CompiledQuery = {
      sql: "(row assignment)",
      base: { table: source, alias: source, derived: index === 0 ? query : clonePlanTree(query) },
      joins: [],
      select: [
        {
          expression: { kind: "column", reference: `${source}.value${String(index + 1)}` },
          alias: column,
        },
      ],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    return { column, expression: { kind: "subquery", block } };
  });
}

/** Wraps compound members into the set-operation source the executor folds left to right. */
export function compoundSelectBlock(
  sql: string,
  blocks: CompiledQuery[],
  ops: SetOperator[],
  tail: SelectTail,
  nextSequence: () => number,
): CompiledQuery {
  // Set-operation output columns are the first member's, so ordinals resolve against them.
  const pendingSetOrder = blocks.some(planHasPendingSelectShapes);
  if (!pendingSetOrder) {
    tail = { ...tail, orderBy: resolveOrderByOrdinals(tail.orderBy, setOutputSelect(blocks[0])) };
  }
  return {
    sql,
    base: {
      table: mint("union", nextSequence()),
      alias: mint("union alias"),
      union: { blocks, ops },
    },
    joins: [],
    select: [{ expression: { kind: "wildcard" }, alias: "*" }],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: tail.orderBy,
    ...(pendingSetOrder ? { pendingSetOrder: true as const } : {}),
    ...(tail.limit === undefined ? {} : { limit: tail.limit }),
    ...(tail.offset === undefined ? {} : { offset: tail.offset }),
    ...(tail.limitWithTies === true ? { limitWithTies: true } : {}),
    ...(tail.limitParameter === undefined ? {} : { limitParameter: tail.limitParameter }),
    ...(tail.offsetParameter === undefined ? {} : { offsetParameter: tail.offsetParameter }),
  };
}

/**
 * Desugars ORDER BY expressions the way windows already hide their machinery: each expression
 * either reuses a structurally identical select item's alias or becomes a hidden "(order N)"
 * select item, the ordering (and LIMIT/OFFSET) applies inside that block, and an outer block
 * projects only the visible aliases away from a derived source. Runs in the shared assembly,
 * so the builder and SQL front ends produce identical plans. Schema-bound wildcard blocks reach
 * this function with concrete items; only a manually constructed unresolved wildcard plan keeps
 * the named-column restriction. DISTINCT's output would change if hidden expressions joined its
 * grouping, so it keeps the selected-column restriction.
 */
/**
 * Whether an ORDER BY item has to travel as a hidden select item: any expression, and also a
 * column the select list does not already carry. The standard lets a query sort by a column of
 * its source that it does not return, and hiding it is how this engine keeps the value
 * available to the sort without returning it.
 */
const deferredDistinctOrderErrors = new WeakSet();

export function hasDeferredDistinctOrderError(block: CompiledQuery): boolean {
  return deferredDistinctOrderErrors.has(block);
}

function orderNeedsHiddenColumn(expression: Expression, parts: SelectBlockParts): boolean {
  if (expression.kind !== "column") return true;
  if (parts.select.some((item) => item.expression.kind === "wildcard")) return false;
  if (isResolvedOrderTarget(expression)) return false;
  const reference = expression.reference;
  if (isMinted(reference)) {
    return !parts.select.some((item) => item.alias === reference);
  }
  const idSource = identifierSource(expression);
  const isUnqualified =
    idSource !== undefined ? idSource.parts.length === 1 : !reference.includes(".");
  // An output alias answers only an unqualified name: `ORDER BY c.id` under
  // `SELECT o.id, c.name` sorts by c's column, not by the output named `id` (PostgreSQL).
  return !parts.select.some((item) => {
    if (isUnqualified) {
      if (isAnonymousExpressionItem(item)) return false;
      const original = orderVisibleAliases.get(item);
      if (original !== undefined) return original === reference;
      const sep = item.alias.indexOf(NUL);
      const base = sep > 0 ? item.alias.slice(0, sep) : item.alias;
      return base === reference;
    }
    return (
      item.expression.kind === "column" &&
      identifierSource(item.expression)?.parts.length !== 1 &&
      item.expression.reference === reference
    );
  });
}

/**
 * Structural expression signature that preserves single-part vs qualified `identifierSource`
 * distinctions (e.g. quoted column `"b.v"` vs qualified `b.v`).
 */
export function expressionSignatureWithIdentifiers(expression: Expression): string {
  const id = encodeQueryIdentity(expression);
  if (expression.kind === "column") {
    const parts = identifierSource(expression)?.parts ?? expression.reference.split(".");
    return `${id}${NUL}id:${parts.join(NUL)}`;
  }
  const children = childExpressions(expression);
  if (children.length === 0) return id;
  return `${id}${NUL}[${children.map(expressionSignatureWithIdentifiers).join(",")}]`;
}

function assembleOrderByExpressionBlock(
  parts: SelectBlockParts,
  nextSequence: () => number,
): CompiledQuery {
  if (parts.select.some((item) => item.expression.kind === "wildcard")) {
    throw new TypeError(
      "ORDER BY expressions require a named select list; SELECT * orders by column names only",
    );
  }
  for (const order of parts.orderBy) {
    if (!orderNeedsHiddenColumn(order.expression, parts)) continue;
    // A bare literal is almost always a SQL ordinal (ORDER BY 2); sorting by a constant would
    // silently do nothing. Valid ordinals have already resolved; a remaining literal is invalid.
    if (
      order.expression.kind === "literal" &&
      !groupingMaskLiterals.has(order.expression) &&
      (!recordDeclaredTypes || selectListPosition(order.expression, "ORDER BY", 0) !== undefined)
    ) {
      throw new TypeError("ORDER BY position is outside the select list");
    }
  }
  const selectSignatures = new Map<string, string>();
  for (const item of parts.select) {
    const sig = expressionSignatureWithIdentifiers(item.expression);
    if (!selectSignatures.has(sig)) selectSignatures.set(sig, item.alias);
  }
  const hiddenItems: SelectItem[] = [];
  const rewrittenOrder = parts.orderBy.map((order) => {
    if (!orderNeedsHiddenColumn(order.expression, parts)) return order;
    const existingAlias = selectSignatures.get(
      expressionSignatureWithIdentifiers(order.expression),
    );
    if (existingAlias !== undefined) {
      const rewritten: Expression = { kind: "column", reference: existingAlias };
      resolvedOrderTargets.add(rewritten);
      if (existingAlias.includes(".")) {
        rememberIdentifierSource(rewritten, [existingAlias], [true]);
      }
      return {
        ...order,
        expression: rewritten,
      };
    }
    const alias = mint("order", hiddenItems.length + 1);
    hiddenItems.push({ expression: order.expression, alias });
    return {
      ...order,
      expression: { kind: "column", reference: alias } satisfies Expression,
    };
  });
  // Every ordering expression matched a visible select item — no hidden columns, no wrap.
  if (hiddenItems.length === 0) {
    return assembleBlock({ ...parts, orderBy: rewrittenOrder }, nextSequence);
  }
  if (parts.distinct) {
    if (!recordDeclaredTypes) {
      throw new TypeError("SELECT DISTINCT orders by selected columns or output aliases only");
    }
    const block = assembleBlock({ ...parts, orderBy: [] }, nextSequence);
    deferredDistinctOrderErrors.add(block);
    return block;
  }
  // Once hidden columns exist, the visible projection is wrapped in a derived table. Visible
  // output names such as `people.id` are legal result labels but are not legal internal column
  // references there — the dot would be read as the vanished `people` source qualifier. Carry
  // every visible value through a private dot-free name and restore its public label outside.
  const visibleInner = parts.select.map((item, index) => {
    const renamed = item.alias.includes(".");
    const mapped = rowSelectItem(item, {
      alias: renamed ? mint("order visible", index + 1) : item.alias,
    });
    if (renamed) {
      const sep = item.alias.indexOf(NUL);
      orderVisibleAliases.set(mapped, sep > 0 ? item.alias.slice(0, sep) : item.alias);
    }
    return mapped;
  });
  const visibleAlias = new Map(
    parts.select.map(
      (item, index) => [item.alias, visibleInner[index]?.alias ?? item.alias] as const,
    ),
  );
  const innerOrder = rewrittenOrder.map((order) => {
    const orderExpr = order.expression;
    if (orderExpr.kind !== "column") return order;
    if (isResolvedOrderTarget(orderExpr) || isMinted(orderExpr.reference)) {
      const alias = visibleAlias.get(orderExpr.reference);
      if (alias === undefined || alias === orderExpr.reference) return order;
      const rewritten: Expression = { kind: "column", reference: alias };
      resolvedOrderTargets.add(rewritten);
      return { ...order, expression: rewritten };
    }
    const idSource = identifierSource(orderExpr);
    const isUnqualified =
      idSource !== undefined ? idSource.parts.length === 1 : !orderExpr.reference.includes(".");
    if (!isUnqualified) return order;
    const matchIndices: number[] = [];
    for (let i = 0; i < parts.select.length; i++) {
      const item = parts.select[i];
      if (item === undefined || isAnonymousExpressionItem(item)) continue;
      const sep = item.alias.indexOf(NUL);
      const base = sep > 0 ? item.alias.slice(0, sep) : item.alias;
      if (base === orderExpr.reference) matchIndices.push(i);
    }
    if (matchIndices.length === 1 && matchIndices[0] !== undefined) {
      const alias = visibleInner[matchIndices[0]]?.alias;
      if (alias === undefined || alias === orderExpr.reference) return order;
      const rewritten: Expression = { kind: "column", reference: alias };
      resolvedOrderTargets.add(rewritten);
      return { ...order, expression: rewritten };
    }
    // Leave duplicate aliases (including dotted aliases whose original base name is preserved in
    // `orderVisibleAliases`) for post-binding `resolveOrderByAliases` so `id` vs `t.id` compares
    // after qualification and before constant folding.
    return order;
  });
  const inner = assembleBlock(
    { ...parts, select: [...visibleInner, ...hiddenItems], orderBy: innerOrder },
    nextSequence,
  );
  const source = derivedTableSource(inner, mint("ordered"), nextSequence);
  return {
    sql: parts.sql,
    base: source,
    joins: [],
    select: parts.select.map((item, index) =>
      rowSelectItem(item, {
        expression: {
          kind: "column",
          reference: visibleInner[index]?.alias ?? item.alias,
        } satisfies Expression,
      }),
    ),
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
}

/**
 * True when a block trims its rows with LIMIT, OFFSET, or a placeholder for either. A rewrite
 * that moves a filter or a limit across such a block changes which rows the window sees, so every
 * "does this block page its rows" guard goes through here: reading only the literal fields lets
 * `LIMIT ?`, `OFFSET ?`, and a bare `OFFSET n` slip past and the predicate run before the window.
 */
export function blockHasRowWindow(block: Omit<SelectTail, "orderBy">): boolean {
  return (
    block.limit !== undefined ||
    block.offset !== undefined ||
    block.limitParameter !== undefined ||
    block.offsetParameter !== undefined
  );
}

/**
 * Detects a pure projection wrapper over one derived block — the shape the ORDER-BY-expression
 * desugar emits: no joins, filters, grouping, ordering, or paging of its own, and every select
 * item passing an inner output alias through under the same name. Whole-plan strategies (the
 * streamed scan today) run the inner block and project its result, so a hidden ordering column
 * never changes which execution paths a query is eligible for — `.search()` performs the same
 * whether or not the caller also selects the score.
 */
export function transparentProjectionSource(
  plan: CompiledQuery,
  options?: { readonly allowRenames?: boolean },
): { inner: CompiledQuery; aliases: string[] } | undefined {
  if (
    plan.joins.length > 0 ||
    plan.predicates.length > 0 ||
    plan.groupBy.length > 0 ||
    plan.having.length > 0 ||
    plan.orderBy.length > 0 ||
    blockHasRowWindow(plan)
  ) {
    return undefined;
  }
  const inner = plan.base.derived;
  if (
    inner === undefined ||
    plan.base.union !== undefined ||
    plan.base.windowed !== undefined ||
    plan.base.recursive !== undefined
  ) {
    return undefined;
  }
  if (inner.select[0]?.expression.kind === "wildcard") return undefined;
  const innerAliases = new Set(inner.select.map((item) => item.alias));
  const aliases: string[] = [];
  for (const item of plan.select) {
    if (item.expression.kind !== "column") return undefined;
    const reference = item.expression.reference;
    if (reference !== item.alias && options?.allowRenames !== true) return undefined;
    if (!innerAliases.has(reference)) return undefined;
    aliases.push(item.alias);
  }
  if (aliases.length === 0) return undefined;
  return { inner, aliases };
}

/** Projects a result to a wrapper's visible aliases, preserving row order. */
export function projectResultColumns(result: QueryResult, aliases: readonly string[]): QueryResult {
  return copyQueryResultExternalization(result, {
    columns: [...aliases],
    columnDomains: aliases.map((alias) => {
      const position = result.columns.indexOf(alias);
      return position < 0 ? null : (result.columnDomains[position] ?? null);
    }),
    rows: result.rows.map((row) => {
      const projected: QueryRow = {};
      for (const alias of aliases) projected[alias] = row[alias] ?? null;
      return projected;
    }),
  });
}

/** Names a derived (subquery or expanded CTE) source under the shared sequence. */
export function derivedTableSource(
  derived: CompiledQuery,
  alias: string,
  nextSequence: () => number,
): TableSource {
  return { table: mint("derived", nextSequence(), alias), alias, derived };
}

/** The parser's LIMIT range contract, shared with the typed builder. */
export function validateLimit(limit: number): number {
  // LIMIT 0 is a legal, empty page: PostgreSQL returns no rows, and clients use it to read a
  // result's column shape without fetching data.
  if (!Number.isSafeInteger(limit) || limit < 0 || limit > 100_000)
    throw new RangeError("LIMIT must be between 0 and 100,000");
  return limit;
}

/**
 * Applies a CTE's declared column names to the block that fills it. The names are positional, so
 * the count has to match; a wildcard has no names to replace until its input schema is known,
 * which is later than this.
 */
function remapRenamedOrderBy(
  block: CompiledQuery,
  oldSelect: readonly SelectItem[],
  newSelect: readonly SelectItem[],
): void {
  if (block.orderBy.length === 0) return;
  const baseAliasOf = (alias: string): string => {
    const sep = alias.indexOf(NUL);
    return sep > 0 ? alias.slice(0, sep) : alias;
  };
  const remapResolvedTargets = (node: Expression): Expression => {
    if (node.kind === "column") {
      if (!isResolvedOrderTarget(node)) return node;
      const idx = oldSelect.findIndex((item) => item.alias === node.reference);
      if (idx === -1) return node;
      const nextAlias = newSelect[idx]?.alias;
      if (nextAlias === undefined || nextAlias === node.reference) return node;
      const rewritten: Expression = { kind: "column", reference: nextAlias };
      resolvedOrderTargets.add(rewritten);
      if (nextAlias.includes(".")) rememberIdentifierSource(rewritten, [nextAlias], [true]);
      return rewritten;
    }
    if (node.kind === "subquery" || node.kind === "exists") return node;
    return mapChildExpressions(node, remapResolvedTargets);
  };
  block.orderBy = block.orderBy.map((order) => {
    const expr = order.expression;
    if (expr.kind !== "column") {
      return { ...order, expression: remapResolvedTargets(expr) };
    }
    const prevTargets = renamedOrderAliasTargets.get(expr);
    if (prevTargets !== undefined) {
      const remapped = prevTargets.map((oldAlias) => {
        const idx = oldSelect.findIndex((item) => item.alias === oldAlias);
        return idx === -1 ? oldAlias : (newSelect[idx]?.alias ?? oldAlias);
      });
      renamedOrderAliasTargets.set(expr, remapped);
      return order;
    }
    if (nonOutputOrderColumns.has(expr)) return order;
    if (isResolvedOrderTarget(expr)) {
      return { ...order, expression: remapResolvedTargets(expr) };
    }
    if (isMinted(expr.reference)) return order;
    const colParts = columnExprParts(expr);
    if (colParts === undefined || colParts.qualifier !== undefined) return order;
    const oldIndices: number[] = [];
    oldSelect.forEach((item, idx) => {
      if (!isAnonymousExpressionItem(item) && baseAliasOf(item.alias) === colParts.column) {
        oldIndices.push(idx);
      }
    });
    if (oldIndices.length === 0) {
      nonOutputOrderColumns.add(expr);
      return order;
    }
    if (oldIndices.length > 1) {
      // Defer duplicate-alias equivalence to typed lowering (`sameOrderExpression`), storing the
      // renamed output alias names so projection pruning cannot invalidate positional indices.
      const targetAliases = oldIndices
        .map((idx) => newSelect[idx]?.alias)
        .filter((alias): alias is string => alias !== undefined);
      if (targetAliases.length > 1) renamedOrderAliasTargets.set(expr, targetAliases);
      return order;
    }
    const nextAlias = newSelect[oldIndices[0] ?? 0]?.alias;
    if (nextAlias === undefined) return order;
    const rewritten: Expression = { kind: "column", reference: nextAlias };
    resolvedOrderTargets.add(rewritten);
    if (nextAlias.includes(".")) rememberIdentifierSource(rewritten, [nextAlias], [true]);
    return { ...order, expression: rewritten };
  });
}

/** The query whose select list names the outputs of `block`: a set operation's first member. */
function namingMember(block: CompiledQuery): CompiledQuery {
  const first = block.base.union?.blocks[0];
  return first !== undefined && block.select[0]?.expression.kind === "wildcard"
    ? namingMember(first)
    : block;
}

/** A CTE, as messages name it. */
const withQuery = (name: string): string => `WITH query "${name}"`;

/**
 * Names for a select list that is not known yet. `WITH q(a, b) AS (SELECT * …) … FROM q r(c)`: a
 * second list hides only the names it covers.
 */
function addPendingNames(block: CompiledQuery, columns: readonly string[], name: string): void {
  const before = block.pendingOutputAliases?.columns ?? [];
  block.pendingOutputAliases = {
    columns: [...columns, ...before.slice(columns.length)],
    sourceName: name,
  };
}

/** `name` is the relation the names are for, as messages show it. */
function renameBlockOutputs(block: CompiledQuery, columns: readonly string[], name: string): void {
  // Set-operation output names come from the first member. Its width may itself be pending on a
  // wildcard, so preserve the alias list on the compound until all members have schema-bound.
  if (block.base.union !== undefined && block.select[0]?.expression.kind === "wildcard") {
    const first = block.base.union.blocks[0];
    if (first === undefined || planHasPendingSelectShapes(first)) {
      addPendingNames(block, columns, name);
      return;
    }
    const named = namingMember(first);
    const oldSelect = named.select;
    renameBlockOutputs(first, columns, name);
    remapRenamedOrderBy(block, oldSelect, named.select);
    return;
  }
  if (block.pendingSelectShape !== undefined) {
    addPendingNames(block, columns, name);
    return;
  }
  if (block.select.some((item) => item.expression.kind === "wildcard")) {
    throw new TypeError(`A column list needs named columns in the query body: ${name}`);
  }
  if (block.select.length !== columns.length) {
    if (name === ARRAY_SUBQUERY) throw new TypeError("subquery must return only one column");
    if (name === ROW_ASSIGNMENT)
      throw new TypeError("number of columns does not match number of values");
    // The list may name only the first columns.
    if (!recordDeclaredTypes || columns.length > block.select.length)
      throw new TypeError(
        `${name} has ${String(block.select.length)} columns available but ${String(columns.length)} columns specified`,
      );
  }
  const oldSelect = block.select;
  const seenAliases = new Set<string>();
  block.select = oldSelect.map((item, index) => {
    // Under a new list a repeated name may stand alone: `p(a, a) … FROM p q(b)` has b and a.
    const base = columns[index] ?? ownName(item.alias);
    let uniqueAlias = base;
    if (seenAliases.has(uniqueAlias)) {
      let suffix = 2;
      while (seenAliases.has(numbered(base, suffix))) suffix += 1;
      uniqueAlias = numbered(base, suffix);
    }
    seenAliases.add(uniqueAlias);
    return rowSelectItem(
      item,
      {
        alias: uniqueAlias,
      },
      base,
    );
  });
  remapRenamedOrderBy(block, oldSelect, block.select);
}

/**
 * `TIMESTAMP '2026-01-02 03:04:05'` — the standard's spelling, which writes a space where ISO
 * writes a T and leaves the time off entirely for midnight. A literal without a zone is UTC, the
 * same reading `DATE` already takes and the same one every datetime in a Minnow database has.
 */
function jsonTableColumnValue(
  column: {
    type: SqlColumnType;
    integer?: true;
    sqlDomain?: SqlDomain;
  },
  value: unknown,
): QueryValue {
  if (value === null || value === undefined) return null;
  if (value instanceof JsonNumber) value = value.text;
  if (column.sqlDomain !== undefined) {
    const input =
      column.sqlDomain.kind === "array" && typeof value !== "string"
        ? boundedJsonText(value, false)
        : value;
    return normalizeSqlDomainValue(column.sqlDomain, input);
  }
  if (column.type === "string") {
    return typeof value === "string" ? value : boundedJsonText(value, false);
  }
  if (column.type === "boolean") {
    if (typeof value !== "boolean")
      throw new TypeError("JSON_TABLE boolean column needs a boolean");
    return value;
  }
  if (column.type === "number") {
    const number = typeof value === "number" ? value : Number(value);
    if (!Number.isFinite(number) || (column.integer === true && !Number.isSafeInteger(number))) {
      throw new TypeError("JSON_TABLE numeric column has an invalid value");
    }
    return number;
  }
  let date: Date;
  if (value instanceof Date) date = value;
  else if (typeof value === "string") date = datetimeText(value);
  else if (typeof value === "number") date = new Date(value);
  else throw new TypeError("JSON_TABLE datetime is invalid");
  if (!Number.isFinite(dateMilliseconds(date))) {
    throw new TypeError("JSON_TABLE datetime is invalid");
  }
  return date;
}

function timestampLiteral(text: string): Date {
  const date = parseSqlTimestampText(text);
  if (date === undefined) throw new TypeError(`Invalid TIMESTAMP literal: ${text}`);
  return date;
}

/**
 * A frame offset literal's significant digits and power of ten (value = digits × 10^exponent),
 * read from its text: `zero` when every mantissa digit is 0, whatever the exponent. Null when
 * the text is not a plain decimal literal.
 */
function frameOffsetDigits(
  literal: string,
): { readonly digits: string; readonly exponent: number; readonly zero: boolean } | null {
  const match = /^(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/u.exec(literal);
  if (match === null) return null;
  const [, whole = "", fraction = "", exponent = "0"] = match;
  if (whole === "" && fraction === "") return null;
  const digits = `${whole}${fraction}`.replace(/^0+/u, "");
  return { digits, exponent: Number(exponent) - fraction.length, zero: digits === "" };
}

/**
 * A ROWS / GROUPS frame offset as PostgreSQL's numeric → bigint cast reads it: rounded half away
 * from zero, exactly from the digits (`2.5` is 3, `0.4999…` is 0). Huge exponents never build
 * huge numbers: past 20 integer digits the value is out of bigint range, and below 0.1 it is 0.
 */
function roundedFrameOffset(literal: {
  readonly digits: string;
  readonly exponent: number;
}): bigint {
  const { digits, exponent } = literal;
  if (digits === "") return 0n;
  if (digits.length + exponent > 20) return 10n ** 20n;
  if (exponent >= 0) return BigInt(digits) * 10n ** BigInt(exponent);
  if (digits.length + exponent < 0) return 0n;
  const coefficient = BigInt(digits);
  const divisor = 10n ** BigInt(-exponent);
  let rounded = coefficient / divisor;
  if ((coefficient % divisor) * 2n >= divisor) rounded += 1n;
  return rounded;
}

export function validateOffset(offset: number): number {
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > 100_000_000)
    throw new RangeError("OFFSET must be between 0 and 100,000,000");
  return offset;
}

/**
 * An ordered-set aggregate with OVER (next/ only, refused when it is lowered) reads the rows of
 * a group, not the groups: there it is typed as the plain aggregate it was written as.
 */
function orderedSetOverGroups(
  window: Extract<Expression, { kind: "window" }>,
): Extract<Expression, { kind: "window" }> {
  const { name, argument, partitionBy } = window;
  if (argument === undefined || !isOrderedSet(name)) return window;
  return {
    ...window,
    partitionBy: [],
    argument: {
      kind: "call",
      name,
      arguments: [copyLoweredStructured(argument), ...partitionBy],
      aggregateOrderBy: [{ expression: argument, direction: "asc" }],
    },
  };
}

/**
 * Rewrites a block with window select items into a wrapper over a windowed source: the inner
 * block computes every non-window item plus hidden partition and ordering columns, the window
 * columns append after execution, and the wrapper projects the visible aliases and applies the
 * block's ORDER BY and LIMIT after window computation, as SQL requires.
 *
 * The inner block carries the grouping when there is one. SQL evaluates windows after GROUP BY
 * and HAVING, so a window over a grouped block ranks the groups — `ROW_NUMBER() OVER (PARTITION
 * BY category ORDER BY SUM(total) DESC)` — and its partition and ordering expressions are read
 * from the grouped output, aggregates included.
 */
function desugarWindows(
  sql: string,
  base: TableSource,
  joins: JoinPlan[],
  select: SelectItem[],
  predicates: Predicate[],
  groupBy: Expression[],
  having: Predicate[],
  tail: SelectTail,
  nextSequence: () => number,
): CompiledQuery {
  const grouped = groupBy.length > 0 || select.some((item) => hasAggregate(item.expression));
  const groupExpressions = new Set(groupBy.map((expression) => encodeQueryIdentity(expression)));
  /**
   * What a window may read once the rows it sees are groups: an aggregate over the group, a
   * GROUP BY expression, or a constant — the same rule the select list itself follows.
   */
  const readableWhenGrouped = (expression: Expression): boolean =>
    hasAggregate(expression) ||
    expressionColumns(expression).length === 0 ||
    groupExpressions.has(encodeQueryIdentity(expression));
  const internalAliases = select.map((item, index) =>
    item.alias.includes(".") ? mint("window visible", index + 1) : item.alias,
  );
  const innerSelect: SelectItem[] = select.flatMap((item, index) =>
    containsWindow(item.expression)
      ? []
      : [rowSelectItem(item, { alias: internalAliases[index] ?? item.alias })],
  );
  const windows: WindowSpec[] = [];
  let hidden = 0;
  const hiddenExpressions = new Map<string, string>();
  const repeatable = (expression: Expression): boolean =>
    !(expression.kind === "call" && volatileScalarFunctionNames.has(expression.name)) &&
    childExpressions(expression).every(repeatable);

  // PostgreSQL computes an item of the select list once for the window clauses that repeat it, or
  // that name it (DISTINCT ON): a second `nextval`, or a second subquery to plan, is not the same.
  const selected = new Map<Expression, string>();
  if (recordDeclaredTypes)
    select.forEach(({ expression, alias }, index) => {
      if (expression.kind === "wildcard" || containsWindow(expression)) return;
      const internal = internalAliases[index] ?? alias;
      selected.set(expression, internal);
      if (containsSubquery(expression) && repeatable(expression))
        hiddenExpressions.set(expressionSignatureWithIdentifiers(expression), internal);
    });

  /** A name for one more column the inner block computes for the wrapper to read back. */
  const hide = (expression: Expression): string => {
    const shared = selected.get(expression);
    if (shared !== undefined) return shared;
    const key = repeatable(expression) ? expressionSignatureWithIdentifiers(expression) : undefined;
    const existing = key === undefined ? undefined : hiddenExpressions.get(key);
    if (existing !== undefined) return existing;
    hidden += 1;
    const alias = mint("window", hidden);
    innerSelect.push({ expression, alias });
    if (key !== undefined) hiddenExpressions.set(key, alias);
    return alias;
  };

  /** Registers one window under the output name the wrapper will read it by. */
  const registerWindow = (
    written: Extract<Expression, { kind: "window" }>,
    alias: string,
  ): void => {
    const expression = grouped ? orderedSetOverGroups(written) : written;
    // Full-text nodes evaluate against a scanned base table; a window's hidden columns
    // compute over the windowed wrapper where no such scan exists.
    const windowInputs = childExpressions(expression);
    if (windowInputs.some(containsFtsExpression)) {
      throw new TypeError("Full-text MATCH and BM25 are not supported inside OVER(...)");
    }
    if (grouped && !windowInputs.every(readableWhenGrouped)) {
      throw new TypeError(
        `OVER(...) must use aggregates or GROUP BY expressions in a grouped query: ${alias}`,
      );
    }
    if (windowInputs.some(containsWindow)) {
      throw new TypeError("Window functions cannot be nested inside OVER(...)");
    }
    windows.push(
      completeWindowInputs(
        expression,
        {
          alias,
          name: expression.name,
          partitionAliases: expression.partitionBy.map(hide),
          orderAliases: expression.orderBy.map((order) => {
            const mapped = {
              alias: hide(order.expression),
              direction: order.direction,
              ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
            };
            if (explicitOrderDirections.has(order)) explicitOrderDirections.add(mapped);
            return mapped;
          }),
          ...(expression.argument === undefined
            ? {}
            : { argumentAlias: hide(expression.argument) }),
          ...(expression.offset === undefined ? {} : { offset: expression.offset }),
          ...(expression.fallback === undefined ? {} : { fallback: expression.fallback }),
          ...(expression.frame === undefined ? {} : { frame: expression.frame }),
        },
        hide,
      ),
    );
  };

  /**
   * Splits an expression across the two sides of the rewrite. A window becomes a windowed
   * column; a subtree with no window in it becomes an inner column, computed before the windows
   * run; anything holding a window somewhere below keeps its shape and has its children split
   * the same way. The wrapper then evaluates what comes back — which is how
   * `revenue - LAG(revenue) OVER (ORDER BY month)` works: the subtraction happens after the
   * window, over two columns the windowed source hands it.
   */
  const split = (expression: Expression): Expression => {
    if (expression.kind === "window") {
      const alias = mint("window column", windows.length);
      registerWindow(expression, alias);
      return { kind: "column", reference: alias };
    }
    if (!containsWindow(expression)) {
      return { kind: "column", reference: hide(expression) };
    }
    // next/ lowers the parser's unary minus to `neg`, which keeps x's type; a hidden -1 column
    // would make it an int4 multiplication.
    if (recordDeclaredTypes && expression.kind === "binary" && isUnaryMinus(expression)) {
      return { ...expression, right: split(expression.right) };
    }
    if (expression.kind === "call" && expression.name === "CAST") {
      // The target type stays a literal beside the window: catalog binding recognizes a text
      // rendering by it, which is how `CAST(LAG(at) OVER (…) AS TEXT)` learns that `at` is a
      // TIMESTAMP column and drops the `+00`.
      const [operand, target] = expression.arguments;
      if (operand !== undefined && target?.kind === "literal") {
        return { ...expression, arguments: [split(operand), target] };
      }
    }
    return mapChildExpressions(expression, split);
  };

  const projections = select.map((item, index) => {
    const internalAlias = internalAliases[index] ?? item.alias;
    if (!containsWindow(item.expression)) {
      return rowSelectItem(item, {
        expression: { kind: "column" as const, reference: internalAlias },
      });
    }
    // A window that is the whole select item carries a private source-safe name through the
    // windowed source, then the wrapper restores the public output alias.
    if (item.expression.kind === "window") {
      registerWindow(item.expression, internalAlias);
      return rowSelectItem(item, {
        expression: { kind: "column" as const, reference: internalAlias },
      });
    }
    return rowSelectItem(item, { expression: split(item.expression) });
  });
  if (innerSelect.length === 0) {
    innerSelect.push({
      expression: { kind: "literal", value: 1 },
      alias: mint("window", 0),
    });
  }
  // Window evaluation replaces the FROM sources with one synthetic source. A qualified ORDER
  // BY that names a selected column must therefore follow that value through its output alias;
  // leaving `a.id` in the wrapper would try to resolve the vanished table alias `a`.
  const windowTail: SelectTail = {
    ...tail,
    orderBy: tail.orderBy.map((order) => {
      const orderExpr = order.expression;
      if (orderExpr.kind !== "column") return order;
      if (isResolvedOrderTarget(orderExpr)) return order;
      const reference = orderExpr.reference;
      const idSource = identifierSource(orderExpr);
      const isUnqualified =
        idSource !== undefined ? idSource.parts.length === 1 : !reference.includes(".");
      if (isUnqualified) return order;
      const bare = reference.split(".").at(-1) ?? reference;
      const selectedIndex = select.findIndex(
        (item) =>
          (item.expression.kind === "column" &&
            identifierSource(item.expression)?.parts.length !== 1 &&
            item.expression.reference === reference) ||
          (!isAnonymousExpressionItem(item) && item.alias === bare),
      );
      const selected = selectedIndex < 0 ? undefined : select[selectedIndex];
      const projected = selectedIndex < 0 ? undefined : projections[selectedIndex];
      const internalReference =
        projected?.expression.kind === "column" ? projected.expression.reference : selected?.alias;
      if (selected === undefined || internalReference === undefined) return order;
      const rewritten: Expression = { kind: "column", reference: internalReference };
      if (internalReference === selected.alias) resolvedOrderTargets.add(rewritten);
      return { ...order, expression: rewritten };
    }),
  };
  const inner: CompiledQuery = {
    sql: "(window input)",
    base,
    joins,
    select: innerSelect,
    predicates,
    groupBy,
    having,
    orderBy: [],
  };
  return {
    sql,
    base: {
      table: mint("window", nextSequence()),
      alias: mint("window alias"),
      windowed: { block: inner, windows },
    },
    joins: [],
    select: projections,
    predicates: [],
    groupBy: [],
    having: [],
    ...windowTail,
  };
}

/**
 * Splits a parsed boolean expression into the plan's AND-list of predicates. Top-level ANDs and
 * plain comparisons keep the classic {left, operator, right} shape (so predicate pushdown, zone
 * maps, and the dictionary fast path see exactly what they always saw); any OR/NOT subtree or bare
 * boolean expression becomes a single IS TRUE predicate evaluated with three-valued logic.
 */
export function splitCondition(expression: Expression): Predicate[] {
  const predicates: Predicate[] = [];
  splitConditionInto(expression, predicates);
  return predicates;
}

function splitConditionInto(expression: Expression, out: Predicate[]): void {
  const first = out.length;
  if (expression.kind === "logical" && expression.operator === "and") {
    splitConditionInto(expression.left, out);
    splitConditionInto(expression.right, out);
  } else if (expression.kind === "condition") {
    out.push({
      left: expression.left,
      operator: expression.operator,
      right: expression.right,
      ...(expression.escape === undefined ? {} : { escape: expression.escape }),
    });
  } else {
    out.push({ left: expression, operator: "IS TRUE", right: { kind: "literal", value: null } });
  }
  const aliases = scopedAliasesOf(expression);
  if (aliases === undefined) return;
  for (let index = first; index < out.length; index++) {
    const predicate = out[index];
    if (predicate !== undefined) markScopedAliases(predicate, aliases);
  }
}

/**
 * Rewrites a block's unqualified references to merged join columns. A select-list name is left
 * alone in ORDER BY, which reads output columns first; nested query blocks keep their own scope.
 */
function rewriteMergedReferences(
  parts: Pick<CompiledQuery, "select" | "predicates" | "groupBy" | "having" | "orderBy" | "joins">,
  blockReplacements: ReadonlyMap<string, Expression>,
  joinReplacements?: ReadonlyArray<ReadonlyMap<string, Expression>>,
): void {
  const makeRewrite = (map: ReadonlyMap<string, Expression>) => {
    const rewrite = (expression: Expression): Expression => {
      if (expression.kind === "column") {
        const colParts = columnExprParts(expression);
        const replacement =
          colParts !== undefined && colParts.qualifier === undefined
            ? map.get(colParts.column)
            : undefined;
        return replacement === undefined ? expression : copyLowered(replacement);
      }
      if (expression.kind === "subquery" || expression.kind === "exists") return expression;
      return mapChildExpressions(expression, rewrite);
    };
    return rewrite;
  };
  if (blockReplacements.size > 0) {
    const rewrite = makeRewrite(blockReplacements);
    const aliases = new Set(
      parts.select
        .filter((item) => !isAnonymousExpressionItem(item))
        .map((item) => {
          const orig = orderVisibleOriginalAlias(item);
          if (orig !== undefined) return orig;
          const sep = item.alias.indexOf(NUL);
          return sep > 0 ? item.alias.slice(0, sep) : item.alias;
        }),
    );
    for (const item of parts.select) {
      if (item.expression.kind !== "wildcard") item.expression = rewrite(item.expression);
    }
    for (const predicate of [...parts.predicates, ...parts.having]) {
      predicate.left = rewrite(predicate.left);
      predicate.right = rewrite(predicate.right);
    }
    parts.groupBy = parts.groupBy.map(rewrite);
    for (const order of parts.orderBy) {
      const expression = order.expression;
      if (expression.kind === "column" && !isNonOutputOrderColumn(expression)) {
        const colParts = columnExprParts(expression);
        if (
          colParts !== undefined &&
          colParts.qualifier === undefined &&
          aliases.has(colParts.column)
        ) {
          continue;
        }
      }
      order.expression = rewrite(expression);
    }
  }
  for (let i = 0; i < parts.joins.length; i++) {
    const join = parts.joins[i];
    if (join === undefined) continue;
    const map = joinReplacements !== undefined ? joinReplacements[i] : blockReplacements;
    if (map === undefined || map.size === 0) continue;
    const rewrite = makeRewrite(map);
    join.left = rewrite(join.left);
    join.right = rewrite(join.right);
    if (join.on !== undefined) join.on = rewrite(join.on);
  }
}

/** `FULL JOIN t USING (a)`: the merged `a` is `COALESCE(left.a, t.a)`, PostgreSQL's rule. */
function mergeFullJoinUsing(parts: SelectBlockParts): SelectBlockParts {
  const [join] = parts.joins;
  if (join?.using === undefined) return parts;
  const { using, ...plain } = join;
  const merged = clonePlanTree({ ...parts, joins: [plain] });
  const replacements = new Map<string, Expression>(
    using.map((name) => [
      name,
      {
        kind: "call",
        name: "COALESCE",
        arguments: [
          { kind: "column", reference: `${parts.base.alias}.${name}` },
          { kind: "column", reference: `${join.alias}.${name}` },
        ],
      },
    ]),
  );
  rewriteMergedReferences(merged, replacements);
  return merged;
}

/** Whether any block joins with USING or NATURAL, whose shared columns merge. */
function planHasMergedJoins(plan: CompiledQuery): boolean {
  if (plan.joins.some((join) => join.using !== undefined || join.natural === true)) return true;
  let found = false;
  forEachNestedBlock(plan, (nested) => {
    found ||= planHasMergedJoins(nested);
  });
  const inspect = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      found = planHasMergedJoins(expression.block);
      return;
    }
    childExpressions(expression).forEach(inspect);
  };
  forEachBlockExpression(plan, inspect);
  return found;
}

/**
 * The merged column names of the join at `index` of `sources` (the block's base first): USING's
 * list, or the names a NATURAL join's source shares with the sources before it.
 */
function joinMergedNames(
  sources: readonly TableSource[],
  index: number,
  columnsFor: (source: TableSource) => readonly string[] | undefined,
): string[] {
  const join = sources[index] as JoinPlan | undefined;
  if (join === undefined) return [];
  if (join.using !== undefined) return join.using;
  if (join.natural !== true) return [];
  if (copyMeterActive()) chargeSlotArrays([index]);
  const leftAliases = joinLeftAliasesOf(join);
  const preceding =
    leftAliases === undefined
      ? sources.slice(0, index)
      : sources.slice(0, index).filter((source) => leftAliases.includes(source.alias));
  return (columnsFor(join) ?? []).filter((name) =>
    preceding.some((source) => columnsFor(source)?.includes(name) === true),
  );
}

/**
 * `SELECT *` over USING and NATURAL joins, PostgreSQL's way: each join puts its merged columns
 * first, once, then the rest of its left side, then the rest of its right side. Undefined for a
 * block that merges nothing.
 */
function mergedWildcardColumns(
  block: Pick<CompiledQuery, "base" | "joins">,
  columnsFor: (source: TableSource) => readonly string[] | undefined,
  columnsOf?: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
):
  | Array<{
      name: string;
      reference: string;
      qualifier?: string;
      expr?: Expression;
      type?: MergedJoinType;
    }>
  | undefined {
  if (!block.joins.some((join) => join.using !== undefined || join.natural === true)) {
    return undefined;
  }
  const sources = [block.base, ...block.joins];
  const lookupCols = columnsOf ?? (() => undefined);
  interface WildcardCol {
    name: string;
    reference: string;
    qualifier?: string;
    expr?: Expression;
    type?: MergedJoinType;
  }
  const own = (source: TableSource): WildcardCol[] =>
    (columnsFor(source) ?? []).map((name) => {
      const reference = `${source.alias}.${name}`;
      const type = recordDeclaredTypes
        ? sourceMergedColumnType(source, name, lookupCols, columnTypeOf)
        : undefined;
      return {
        name,
        reference,
        qualifier: source.alias,
        ...(recordDeclaredTypes ? { expr: qualifiedColumnExpr(source.alias, name) } : {}),
        ...(type === undefined ? {} : { type }),
      };
    });
  let committed: WildcardCol[] = [];
  let windowCols = own(block.base);
  const hasFull = recordDeclaredTypes && block.joins.some((item) => item.full === true);
  block.joins.forEach((join, index) => {
    const right = own(join);
    if (isCommaJoinBoundary(join)) {
      committed = [...committed, ...windowCols];
      windowCols = right;
      return;
    }
    const names = joinMergedNames(sources, index + 1, columnsFor);
    if (names.length === 0) {
      windowCols = [...windowCols, ...right];
      return;
    }
    const leftAliases = joinLeftAliasesOf(join);
    const leftSet = leftAliases === undefined ? null : new Set(leftAliases);
    const untouched =
      leftSet === null
        ? []
        : windowCols.filter((col) => col.qualifier === undefined || !leftSet.has(col.qualifier));
    const leftPart =
      leftSet === null
        ? windowCols
        : windowCols.filter((col) => col.qualifier !== undefined && leftSet.has(col.qualifier));
    // USING lists its columns in the written order; NATURAL in the left side's (PostgreSQL 7.2.1).
    const ordered =
      join.using === undefined
        ? [...new Set(leftPart.map((column) => column.name))].filter((name) => names.includes(name))
        : names;
    const merged = ordered.flatMap((name): WildcardCol[] => {
      const column = leftPart.find((candidate) => candidate.name === name);
      if (column === undefined) return [];
      if (hasFull) {
        const expr: Expression = { kind: "column", reference: name };
        if (name.includes(".")) rememberIdentifierSource(expr, [name], [true]);
        return [{ name, reference: name, expr }];
      }
      if (!recordDeclaredTypes) return [column];
      const leftExpr: Expression =
        column.expr ??
        (column.qualifier === undefined
          ? { kind: "column", reference: column.reference }
          : qualifiedColumnExpr(column.qualifier, name));
      const rightRef = `${join.alias}.${name}`;
      const rightExpr: Expression = qualifiedColumnExpr(join.alias, name);
      const leftType = column.type;
      const rightType = sourceMergedColumnType(join, name, lookupCols, columnTypeOf);
      const common = commonMergedJoinType(leftType, rightType);
      if (join.kind === "inner") {
        if (common !== undefined && !mergedTypesEqual(leftType, common)) {
          if (mergedTypesEqual(rightType, common)) {
            return [
              {
                name,
                reference: rightRef,
                qualifier: join.alias,
                expr: rightExpr,
                ...(rightType === undefined ? {} : { type: rightType }),
              },
            ];
          }
          return [
            {
              ...column,
              expr: castExprForMergedType(leftExpr, common),
              type: common,
            },
          ];
        }
        return [column];
      }
      if (common !== undefined && !mergedTypesEqual(leftType, common)) {
        return [
          {
            ...column,
            expr: castExprForMergedType(leftExpr, common),
            type: common,
          },
        ];
      }
      return [column];
    });
    windowCols = [
      ...untouched,
      ...merged,
      ...leftPart.filter((column) => !names.includes(column.name)),
      ...right.filter((column) => !names.includes(column.name)),
    ];
  });
  return [...committed, ...windowCols];
}

/**
 * The source whose columns `source` shows: a correlated subquery wraps its first table in
 * `SELECT b.* FROM b SEMI JOIN …` to read only the rows the outer query asks for.
 */
function unfilteredSource(source: TableSource): TableSource {
  const { derived } = source;
  const [item] = derived?.select ?? [];
  return derived !== undefined &&
    source.columnAliases === undefined &&
    derived.select.length === 1 &&
    item?.expression.kind === "wildcard" &&
    item.expression.table === derived.base.alias &&
    derived.joins.every((join) => join.kind === "semi")
    ? unfilteredSource(derived.base)
    : source;
}

/**
 * USING and NATURAL join columns merge, as in PostgreSQL and SQLite: an unqualified reference to
 * one names the left side's value (`SELECT id … JOIN customers USING (id)`), which for an inner
 * or left join is the column of the earlier source that has it. Each name's left owner needs the
 * schemas, so binding resolves it here, and rewrites a USING condition the parser wrote against
 * the first source when an earlier join supplied the column instead.
 */
export function mergeJoinColumns(
  plan: CompiledQuery,
  columnsOf: (tableName: string) => readonly string[] | undefined,
  columnTypeOf?: MergedJoinColumnTypeLookup,
): CompiledQuery {
  if (!planHasMergedJoins(plan)) return plan;
  const columnsFor = (source: TableSource): readonly string[] | undefined => {
    const columns = unfilteredSource(source);
    return columns.columnAliases ?? sourceWildcardColumns(columns, columnsOf);
  };
  const typeFor = (source: TableSource, name: string): MergedJoinType | undefined =>
    sourceMergedColumnType(unfilteredSource(source), name, columnsOf, columnTypeOf);
  const mergeBlock = (block: CompiledQuery): void => {
    forEachNestedBlock(block, mergeBlock);
    const nested = (expression: Expression): void => {
      if (expression.kind === "subquery" || expression.kind === "exists") {
        mergeBlock(expression.block);
        return;
      }
      childExpressions(expression).forEach(nested);
    };
    forEachBlockExpression(block, nested);
    const sources = [block.base, ...block.joins];
    const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
    const nativeFull = recordDeclaredTypes && block.joins.some((join) => join.full === true);
    interface SurvivingOwner {
      alias: string;
      expr: Expression;
      merged: boolean;
      type: MergedJoinType | undefined;
    }
    const ownersByCol = new Map<string, SurvivingOwner[]>();
    for (const col of columnsFor(block.base) ?? []) {
      ownersByCol.set(col, [
        {
          alias: block.base.alias,
          expr: qualifiedColumnExpr(block.base.alias, col),
          merged: false,
          type: typeFor(block.base, col),
        },
      ]);
    }
    const joinReplacements: Array<Map<string, Expression>> = [];
    let commaWindowStart = -1;
    block.joins.forEach((join, index) => {
      if (isCommaJoinBoundary(join)) commaWindowStart = index;
      const joinCols = columnsFor(join) ?? [];
      const isMerged = join.using !== undefined || join.natural === true;
      if (!isMerged) {
        for (const col of joinCols) {
          const list = ownersByCol.get(col) ?? [];
          list.push({
            alias: join.alias,
            expr: qualifiedColumnExpr(join.alias, col),
            merged: false,
            type: typeFor(join, col),
          });
          ownersByCol.set(col, list);
        }
        const visibleSources =
          commaWindowStart >= 0
            ? block.joins.slice(commaWindowStart, index + 1)
            : index < excludedBaseJoins
              ? block.joins.slice(0, index + 1)
              : [block.base, ...block.joins.slice(0, index + 1)];
        const visibleAliases = new Set(visibleSources.map((source) => source.alias));
        const map = new Map<string, Expression>();
        for (const [col, list] of ownersByCol) {
          const visible = list.filter((entry) => visibleAliases.has(entry.alias));
          if (visible.length === 1 && visible[0]?.merged === true) {
            map.set(col, visible[0].expr);
          }
        }
        joinReplacements.push(map);
        return;
      }
      joinReplacements.push(new Map());
      const names = joinMergedNames(sources, index + 1, columnsFor);
      const mergedSet = new Set(names);
      const conditions: Expression[] | null = nativeFull ? [] : null;
      // One prefix per merged name per join: metered before each is built.
      if (copyMeterActive()) chargeSlotArrays(names.map(() => index + 1));
      const leftAliases = joinLeftAliasesOf(join);
      const leftSet = leftAliases === undefined ? null : new Set(leftAliases);
      const perJoinMergedExprs = new Map<
        string,
        { readonly alias: string; readonly expr: Expression }
      >();
      const owners = names.map((name) => {
        const list = ownersByCol.get(name) ?? [];
        const leftOwners = list.filter((entry) => leftSet === null || leftSet.has(entry.alias));
        const [leftEntry] = leftOwners;
        if (leftEntry === undefined) {
          throw new TypeError(`Join column ${name} is not a column of the join's left side`);
        }
        if (leftOwners.length > 1) {
          throw new TypeError(`column reference "${name}" is ambiguous`);
        }
        if (!joinCols.includes(name)) {
          throw new TypeError(`Join column ${name} is not a column of ${join.alias}`);
        }
        const left = leftEntry.expr;
        const leftOwnerSource =
          sources.find((source) => source.alias === leftEntry.alias) ?? block.base;
        const right: Expression = qualifiedColumnExpr(join.alias, name);
        const leftType = leftEntry.type ?? typeFor(leftOwnerSource, name);
        const rightType = typeFor(join, name);
        const common = commonMergedJoinType(leftType, rightType);
        leftEntry.merged = true;
        if (join.full === true) {
          if (conditions !== null) {
            leftEntry.expr = { kind: "call", name: "COALESCE", arguments: [left, right] };
          }
          leftEntry.type = common ?? leftType ?? rightType;
        } else if (join.kind === "inner") {
          if (common !== undefined && !mergedTypesEqual(leftType, common)) {
            if (mergedTypesEqual(rightType, common)) {
              leftEntry.alias = join.alias;
              leftEntry.expr = right;
              leftEntry.type = rightType;
            } else {
              leftEntry.expr = castExprForMergedType(left, common);
              leftEntry.type = common;
            }
          } else {
            leftEntry.type = leftType;
          }
        } else {
          // LEFT USING/NATURAL (and mirrored RIGHT joins): coerce left to common type if needed.
          if (common !== undefined && !mergedTypesEqual(leftType, common)) {
            leftEntry.expr = castExprForMergedType(left, common);
            leftEntry.type = common;
          } else {
            leftEntry.type = leftType;
          }
        }
        perJoinMergedExprs.set(name, {
          alias: leftEntry.alias,
          expr: copyLowered(leftEntry.expr),
        });
        if (conditions !== null) {
          conditions.push({ kind: "condition", operator: "=", left, right });
        }
        return { owner: leftOwnerSource, leftExpr: left, name };
      });
      markMergedJoinExprs(join, perJoinMergedExprs);
      for (const col of joinCols) {
        if (mergedSet.has(col)) continue;
        const list = ownersByCol.get(col) ?? [];
        list.push({
          alias: join.alias,
          expr: qualifiedColumnExpr(join.alias, col),
          merged: false,
          type: typeFor(join, col),
        });
        ownersByCol.set(col, list);
      }
      if (conditions !== null) {
        // These conditions use the merged left value at this join, before later FULL joins
        // extend it. The final replacement is only for the block's unqualified references.
        join.left = { kind: "literal", value: null };
        join.right = { kind: "literal", value: null };
        join.on = conditions.reduce<Expression>(
          (left, right) => ({ kind: "logical", operator: "and", left, right }),
          { kind: "literal", value: true },
        );
        markMergedJoinColumns(join, names);
        delete join.using;
        delete join.natural;
        return;
      }
      if (
        (join.using !== undefined || (join.natural === true && owners.length > 0)) &&
        (owners.some((entry) => entry.owner !== block.base) ||
          owners.some((entry) => entry.leftExpr.kind !== "column"))
      ) {
        const [only] = owners;
        if (owners.length === 1 && only !== undefined) {
          join.left = copyLowered(only.leftExpr);
          join.right = qualifiedColumnExpr(join.alias, only.name);
          delete join.on;
        } else {
          join.left = { kind: "literal", value: null };
          join.right = { kind: "literal", value: null };
          join.on = owners
            .map<Expression>((entry) => ({
              kind: "condition",
              operator: "=",
              left: copyLowered(entry.leftExpr),
              right: qualifiedColumnExpr(join.alias, entry.name),
            }))
            .reduce((left, right) => ({ kind: "logical", operator: "and", left, right }));
        }
        if (join.natural === true) {
          markMergedJoinColumns(join, names);
          delete join.natural;
        }
      }
    });
    const blockReplacements = new Map<string, Expression>();
    for (const [col, list] of ownersByCol) {
      if (list.length === 1 && list[0]?.merged === true) {
        blockReplacements.set(col, list[0].expr);
      }
    }
    if (blockReplacements.size > 0 || joinReplacements.some((map) => map.size > 0)) {
      rewriteMergedReferences(block, blockReplacements, joinReplacements);
    }
  };
  const merged = clonePlanRoot(plan);
  mergeBlock(merged);
  return merged;
}

/**
 * `JOIN t USING (a, b)` (F401-04): the conjunction of `left.a = t.a` per name. The parser writes
 * it against the block's first source; schema binding rewrites it when an earlier join supplied
 * the column instead (mergeJoinColumns).
 */
function usingCondition(
  leftAlias: string,
  rightAlias: string,
  names: readonly string[],
  leftAliases?: readonly string[],
): Expression {
  return names
    .map<Expression>((name, index) => ({
      kind: "condition",
      operator: "=",
      left: qualifiedColumnExpr(leftAliases?.[index] ?? leftAlias, name),
      right: qualifiedColumnExpr(rightAlias, name),
    }))
    .reduce((accumulated, condition) => ({
      kind: "logical",
      operator: "and",
      left: accumulated,
      right: condition,
    }));
}

/**
 * Numbers every output name that repeats an earlier one: `SELECT a AS c, b AS c` and
 * `SELECT *, total` are valid in PostgreSQL and SQLite, which both return two columns of the same
 * name. A result row is an object keyed by name, so the first keeps the name and each later one
 * becomes `c_2`, `c_3`, … — the rule unnamed expressions (`expression`, `expression_2`) follow.
 */
function numberRepeatedOutputs(items: readonly SelectItem[]): void {
  const explicitBases = recordDeclaredTypes
    ? new Set(items.filter((item) => !anonymousExpressionItems.has(item)).map((item) => item.alias))
    : undefined;
  const aliases = new Set<string>();
  const nextSuffix = new Map<string, number>();
  for (const item of items) {
    // Native display labels survive collision numbering; the 0.x binding/output ids stay identical.
    if (recordDeclaredTypes && rowOutputName(item) === undefined)
      rememberRowOutputName(item, item.alias);
    const mustDeferAnonymous =
      explicitBases !== undefined &&
      anonymousExpressionItems.has(item) &&
      explicitBases.has(item.alias);
    if (mustDeferAnonymous || aliases.has(item.alias)) {
      const base = item.alias;
      let suffix = nextSuffix.get(base) ?? 2;
      while (aliases.has(numbered(base, suffix))) suffix++;
      item.alias = numbered(base, suffix);
      nextSuffix.set(base, suffix + 1);
    }
    aliases.add(item.alias);
  }
}

/** PostgreSQL's name for a subquery's column (FigureColname): the subquery's own column's name. */
function subqueryLabel(expression: Expression): string | undefined {
  if (expression.kind === "exists") return "exists";
  if (expression.kind === "subquery") {
    const [item] = setOutputSelect(expression.block);
    if (item === undefined || item.expression.kind === "wildcard") return undefined;
    return rowOutputName(item) ?? item.alias;
  }
  if (expression.kind !== "call" || expression.name !== "COALESCE") return undefined;
  const [collected] = expression.arguments;
  return collected?.kind === "subquery" && collected.block.sql === ARRAY_SUBQUERY_SQL
    ? "array"
    : undefined;
}

function defaultAlias(expression: Expression): string {
  if (expression.kind === "column")
    return (
      identifierSource(expression)?.parts.at(-1) ??
      expression.reference.split(".").at(-1) ??
      expression.reference
    );
  if (
    expression.kind === "call" &&
    (expression.name === "CAST" || expression.name === "MINNOW_ARRAY_CAST")
  ) {
    // PostgreSQL names `CAST(placed AS DATE)` and `placed::date` after what they cast.
    const operand = expression.arguments[0];
    if (operand?.kind === "column" || operand?.kind === "call") return defaultAlias(operand);
  }
  if (asOperatorChain(expression) !== undefined) return "expression";
  if (recordDeclaredTypes) {
    const label = subqueryLabel(expression);
    if (label !== undefined) return label;
  }
  if (expression.kind === "call" && !isNextOperator(expression.name))
    return isDatePart(expression)
      ? "date_part"
      : (jsonCallSource(expression) ?? expression.name).toLowerCase();
  if (expression.kind === "wildcard")
    return expression.table === undefined ? "*" : `${expression.table}.*`;
  return "expression";
}

/**
 * Whether a numeric literal's digits are well formed: at most one decimal point and an optional
 * exponent (radix 10 only), and underscores only between digits, never leading, trailing, or
 * doubled (T662). PostgreSQL also allows underscores between exponent digits.
 */
function validNumericLiteral(text: string, radix: number): boolean {
  const digits = radix === 16 ? "0-9a-fA-F" : radix === 8 ? "0-7" : radix === 2 ? "01" : "0-9";
  const group = `[${digits}]+(?:_[${digits}]+)*`;
  const exponent = recordDeclaredTypes ? group : "\\d+";
  const pattern =
    radix === 10 ? `^${group}(?:\\.${group})?(?:[eE][+-]?${exponent})?$` : `^${group}$`;
  return new RegExp(pattern).test(text);
}

const parsedNamedPlaceholderMap = new WeakMap<object, ReadonlySet<number> | null>();

function rememberNamedPlaceholders(target: object, named: ReadonlySet<number> | null): void {
  parsedNamedPlaceholderMap.set(target, named);
}

function copyNamedPlaceholders(source: object, target: object): void {
  if (parsedNamedPlaceholderMap.has(source)) {
    parsedNamedPlaceholderMap.set(target, parsedNamedPlaceholderMap.get(source) ?? null);
  }
}

/** Named `$n` placeholders recorded during parsing, or undefined when not captured on `target`. */
export function parsedNamedPlaceholders(target: object): ReadonlySet<number> | null | undefined {
  return parsedNamedPlaceholderMap.get(target);
}

function namedPlaceholdersFromTokens(tokens: readonly Token[]): ReadonlySet<number> | null {
  const named = new Set<number>();
  for (const token of tokens) {
    if (token.kind !== "parameter") continue;
    if (token.text === "") return null;
    named.add(Number(token.text) - 1);
  }
  return named;
}

/**
 * The `$n` placeholders a statement's text names, as 0-based indexes; null for `?` placeholders,
 * which are numbered in order and so leave no gap.
 */
export function namedPlaceholders(sql: string): ReadonlySet<number> | null {
  return namedPlaceholdersFromTokens(tokenize(sql));
}

const ESCAPE_STRING_SIMPLE: ReadonlyMap<string, string> = new Map([
  ["n", "\n"],
  ["t", "\t"],
  ["r", "\r"],
  ["b", "\b"],
  ["f", "\f"],
]);

const isAsciiSpace = (c: number): boolean =>
  c === 32 || c === 9 || c === 10 || c === 13 || c === 12 || c === 11;
const isIdentStart = (c: number): boolean =>
  (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95;
const isIdentPart = (c: number): boolean =>
  (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 95;
const isDigit = (c: number): boolean => c >= 48 && c <= 57;
const isHexDigitOrUnderscore = (c: number): boolean =>
  (c >= 48 && c <= 57) || (c >= 65 && c <= 70) || (c >= 97 && c <= 102) || c === 95;

function tokenize(sql: string): Token[] {
  // next/ refuses NUL anywhere in a statement, a quoted identifier too, as PostgreSQL has no text
  // that holds one (#109 r2): so no SQL text can spell a name the engine mints (`mint`).
  if (recordDeclaredTypes) {
    const nul = sql.indexOf(NUL);
    if (nul >= 0) throw new SqlCompileError("Unsupported SQL character: U+0000", nul, 1);
  }
  const len = sql.length;
  const tokens: Token[] = [];
  let nestingDepth = 0;
  let hasUnicodeStrings = false;
  const push = (token: Token): void => {
    if (tokens.length >= MAX_SQL_TOKENS) {
      throw new SqlCompileError(
        `A SQL statement cannot exceed ${String(MAX_SQL_TOKENS)} tokens`,
        token.start,
        Math.max(token.end - token.start, 1),
      );
    }
    if (token.kind === "punctuation") {
      if (token.text === "(" || token.text === "[") {
        nestingDepth += 1;
        if (nestingDepth > MAX_SQL_NESTING_DEPTH) {
          throw new SqlCompileError(
            `SQL nesting cannot exceed ${String(MAX_SQL_NESTING_DEPTH)} levels`,
            token.start,
            1,
          );
        }
      } else if ((token.text === ")" || token.text === "]") && nestingDepth > 0) {
        nestingDepth -= 1;
      }
    }
    tokens.push(token);
  };
  let index = 0;
  while (index < len) {
    const code = sql.charCodeAt(index);
    if (isAsciiSpace(code)) {
      index += 1;
      while (index < len && isAsciiSpace(sql.charCodeAt(index))) index += 1;
      continue;
    }
    if (code >= 128 && /\s/.test(sql[index] ?? "")) {
      index += 1;
      continue;
    }
    if ((code === 69 || code === 101) && sql.charCodeAt(index + 1) === 39) {
      // E'…': a string with C-style backslash escapes.
      const start = index;
      if (declaredTypesActive()) {
        const scanned = scanEscapeString(
          sql,
          start,
          index + 1,
          () => new SqlCompileError("Unterminated string literal", start, len - start),
        );
        push({ kind: "string", text: scanned.value, start, end: scanned.end });
        index = scanned.end;
        continue;
      }
      index += 2;
      let value = "";
      let closed = false;
      while (index < len) {
        const current = sql[index] ?? "";
        if (current === "'" && sql.charCodeAt(index + 1) === 39) {
          value += "'";
          index += 2;
        } else if (current === "'") {
          index += 1;
          closed = true;
          break;
        } else if (current === "\\") {
          const next = sql[index + 1] ?? "";
          const escaped = ESCAPE_STRING_SIMPLE.get(next);
          if (escaped !== undefined) {
            value += escaped;
            index += 2;
          } else if (next === "x" && /[0-9A-Fa-f]/.test(sql[index + 2] ?? "")) {
            const hex = /^[0-9A-Fa-f]{1,2}/.exec(sql.slice(index + 2, index + 4))?.[0] ?? "";
            value += String.fromCharCode(Number.parseInt(hex, 16));
            index += 2 + hex.length;
          } else if (next === "u" && /^[0-9A-Fa-f]{4}/.test(sql.slice(index + 2, index + 6))) {
            value += String.fromCharCode(Number.parseInt(sql.slice(index + 2, index + 6), 16));
            index += 6;
          } else if (/[0-7]/.test(next)) {
            const octal = /^[0-7]{1,3}/.exec(sql.slice(index + 1, index + 4))?.[0] ?? "";
            value += String.fromCharCode(Number.parseInt(octal, 8));
            index += 1 + octal.length;
          } else {
            value += next;
            index += 2;
          }
        } else {
          value += current;
          index += 1;
        }
      }
      if (!closed) {
        throw new SqlCompileError("Unterminated string literal", start, len - start);
      }
      push({ kind: "string", text: value, start, end: index });
      continue;
    }
    if (
      (code === 85 || code === 117) &&
      sql.charCodeAt(index + 1) === 38 &&
      sql.charCodeAt(index + 2) === 39 &&
      declaredTypesActive()
    ) {
      // U&'…': a string with Unicode escapes, decoded once its UESCAPE clause, if any, is read.
      const start = index;
      index += 3;
      let raw = "";
      for (;;) {
        if (index >= len)
          throw new SqlCompileError("Unterminated string literal", start, len - start);
        if (sql.charCodeAt(index) !== 39) raw += sql[index++] ?? "";
        else if (sql.charCodeAt(index + 1) === 39) {
          raw += "'";
          index += 2;
        } else {
          // A continued part's escapes are read as this one's.
          const continued = quoteContinuation(sql, index + 1);
          if (continued < 0) break;
          index = continued + 1;
        }
      }
      index += 1;
      hasUnicodeStrings = true;
      push({ kind: "string", text: raw, unicode: true, start, end: index });
      continue;
    }
    if (isIdentStart(code)) {
      const start = index++;
      while (index < len && isIdentPart(sql.charCodeAt(index))) index += 1;
      push({ kind: "identifier", text: sql.slice(start, index), start, end: index });
      continue;
    }
    if (isDigit(code) || (code === 46 && isDigit(sql.charCodeAt(index + 1)))) {
      const start = index;
      // T661: 0x/0o/0b integers. The radix prefix is checked before the decimal scan, which
      // would otherwise stop at the letter and leave `x1F` looking like an identifier.
      const nextCode = sql.charCodeAt(index + 1);
      const radix =
        code === 48
          ? nextCode === 120 || nextCode === 88
            ? 16
            : nextCode === 111 || nextCode === 79
              ? 8
              : nextCode === 98 || nextCode === 66
                ? 2
                : undefined
          : undefined;
      if (radix !== undefined) {
        index += 2;
        while (index < len && isHexDigitOrUnderscore(sql.charCodeAt(index))) index += 1;
        const spelled = sql.slice(start, index);
        const digits = sql.slice(
          start + (recordDeclaredTypes && sql.charCodeAt(start + 2) === 95 ? 3 : 2),
          index,
        );
        const value = Number.parseInt(digits.replaceAll("_", ""), radix);
        if (
          !validNumericLiteral(digits, radix) ||
          (!recordDeclaredTypes && !Number.isSafeInteger(value))
        ) {
          throw new SqlCompileError(`Invalid number: ${spelled}`, start, index - start);
        }
        push({
          kind: "number",
          text: Number.isSafeInteger(value)
            ? String(value)
            : String(BigInt(spelled.replaceAll("_", ""))),
          ...(recordDeclaredTypes ? { numericSource: spelled } : {}),
          start,
          end: index,
        });
        continue;
      }
      let hasDot = code === 46;
      let hasUnderscore = false;
      let hasExp = false;
      index += 1;
      // T662: underscores may separate digits.
      while (index < len) {
        const c = sql.charCodeAt(index);
        if (isDigit(c)) {
          index += 1;
        } else if (c === 46) {
          hasDot = true;
          index += 1;
        } else if (c === 95) {
          hasUnderscore = true;
          index += 1;
        } else {
          break;
        }
      }
      // Scientific notation: an exponent marker joins the token only when digits follow, so
      // `1e2` is the numeric constant 100 while `SELECT 1 e` still reads `e` as an alias.
      const expCode = sql.charCodeAt(index);
      if (expCode === 101 || expCode === 69) {
        const signCode = sql.charCodeAt(index + 1);
        const signed = signCode === 43 || signCode === 45 ? 1 : 0;
        if (isDigit(sql.charCodeAt(index + 1 + signed))) {
          hasExp = true;
          index += 2 + signed;
          while (index < len) {
            const c = sql.charCodeAt(index);
            if (isDigit(c)) {
              index += 1;
            } else if (recordDeclaredTypes && c === 95) {
              hasUnderscore = true;
              index += 1;
            } else {
              break;
            }
          }
        }
      }
      const spelled = sql.slice(start, index);
      // Fast path for plain ASCII integer literals (no `.`, `_`, or exponent).
      if (!hasDot && !hasUnderscore && !hasExp) {
        push({ kind: "number", text: spelled, start, end: index });
        continue;
      }
      // `.5` is 0.5. The 0.x engine reads `5.` as 5.0. next/ reads it as PostgreSQL's
      // numeric_in does: a point with no digits after it adds no fraction digit (`5.` is 5,
      // `5.e1` is 50, `1_000.` is 1000), and the constant stays numeric (`5e0`). Every literal
      // takes this path, so one pattern test finds the trailing point for both engines.
      let text = spelled;
      if (code === 46) text = `0${spelled}`;
      else if (/^\d[\d_]*\.(?:[eE][+-]?\d[\d_]*)?$/.test(spelled)) {
        const point = spelled.indexOf(".");
        if (recordDeclaredTypes)
          text = `${spelled.slice(0, point)}e${point + 1 === spelled.length ? "0" : spelled.slice(point + 2)}`;
        else if (!hasUnderscore) text = spelled.replace(".", ".0");
      }
      if (!validNumericLiteral(text, 10))
        throw new SqlCompileError(`Invalid number: ${spelled}`, start, index - start);
      if (hasUnderscore) text = text.replaceAll("_", "");
      push({
        kind: "number",
        text,
        ...(recordDeclaredTypes && text !== spelled ? { numericSource: spelled } : {}),
        start,
        end: index,
      });
      continue;
    }
    if (code === 39) {
      const start = index++;
      const firstQuote = sql.indexOf("'", index);
      if (firstQuote === -1)
        throw new SqlCompileError("Unterminated string literal", start, len - start);
      if (
        sql.charCodeAt(firstQuote + 1) !== 39 &&
        (!declaredTypesActive() || quoteContinuation(sql, firstQuote + 1) < 0)
      ) {
        index = firstQuote + 1;
        push({ kind: "string", text: sql.slice(start + 1, firstQuote), start, end: index });
        continue;
      }
      let value = sql.slice(start + 1, firstQuote);
      index = firstQuote;
      let closed = false;
      while (index < len) {
        if (sql.charCodeAt(index) === 39 && sql.charCodeAt(index + 1) === 39) {
          value += "'";
          index += 2;
        } else if (sql.charCodeAt(index) === 39) {
          // next/ joins constants continued across a newline, as PostgreSQL does; 0.x does not.
          const continued = declaredTypesActive() ? quoteContinuation(sql, index + 1) : -1;
          if (continued >= 0) {
            index = continued + 1;
            continue;
          }
          index += 1;
          closed = true;
          break;
        } else {
          const nextQuote = sql.indexOf("'", index);
          if (nextQuote === -1) break;
          value += sql.slice(index, nextQuote);
          index = nextQuote;
        }
      }
      if (!closed) throw new SqlCompileError("Unterminated string literal", start, len - start);
      push({ kind: "string", text: value, start, end: index });
      continue;
    }
    if (code === 34) {
      const start = index++;
      const firstQuote = sql.indexOf('"', index);
      if (firstQuote === -1) {
        throw new SqlCompileError("Unterminated quoted identifier", start, len - start);
      }
      if (sql.charCodeAt(firstQuote + 1) !== 34) {
        index = firstQuote + 1;
        if (firstQuote === start + 1) {
          throw new SqlCompileError("Quoted identifiers cannot be empty", start, index - start);
        }
        push({
          kind: "identifier",
          text: sql.slice(start + 1, firstQuote),
          quoted: true,
          start,
          end: index,
        });
        continue;
      }
      let value = sql.slice(start + 1, firstQuote);
      index = firstQuote;
      let closed = false;
      while (index < len) {
        if (sql.charCodeAt(index) === 34 && sql.charCodeAt(index + 1) === 34) {
          value += '"';
          index += 2;
        } else if (sql.charCodeAt(index) === 34) {
          index += 1;
          closed = true;
          break;
        } else {
          const nextQuote = sql.indexOf('"', index);
          if (nextQuote === -1) break;
          value += sql.slice(index, nextQuote);
          index = nextQuote;
        }
      }
      if (!closed) {
        throw new SqlCompileError("Unterminated quoted identifier", start, len - start);
      }
      if (value.length === 0) {
        throw new SqlCompileError("Quoted identifiers cannot be empty", start, index - start);
      }
      push({ kind: "identifier", text: value, quoted: true, start, end: index });
      continue;
    }
    if (code === 63) {
      // `?|` and `?&` are JSONB operators; `?||` is a placeholder and then `||`. A lone `?` is a
      // placeholder here, and an operator where one cannot stand (`#additive`).
      const next = sql.charCodeAt(index + 1);
      if (
        recordDeclaredTypes &&
        (next === 38 || (next === 124 && sql.charCodeAt(index + 2) !== 124))
      ) {
        push({ kind: "operator", text: `?${sql[index + 1] ?? ""}`, start: index, end: index + 2 });
        index += 2;
        continue;
      }
      push({ kind: "parameter", text: "", start: index, end: index + 1 });
      index += 1;
      continue;
    }
    if (code === 36) {
      const start = index++;
      const next = sql.charCodeAt(index);
      if (isDigit(next)) {
        index += 1;
        while (index < len && isDigit(sql.charCodeAt(index))) index += 1;
        push({ kind: "parameter", text: sql.slice(start + 1, index), start, end: index });
        continue;
      }
      // $tag$ … $tag$: a dollar-quoted string, whose body is taken verbatim.
      let tagEnd = -1;
      if (next === 36) {
        tagEnd = index;
      } else if (isIdentStart(next)) {
        let j = index + 1;
        while (j < len && isIdentPart(sql.charCodeAt(j))) j += 1;
        if (sql.charCodeAt(j) === 36) tagEnd = j;
      }
      if (tagEnd !== -1) {
        const tag = sql.slice(start, tagEnd + 1);
        const bodyStart = tagEnd + 1;
        const close = sql.indexOf(tag, bodyStart);
        if (close === -1) {
          throw new SqlCompileError("Unterminated dollar-quoted string", start, len - start);
        }
        push({ kind: "string", text: sql.slice(bodyStart, close), start, end: close + tag.length });
        index = close + tag.length;
        continue;
      }
      throw new SqlCompileError("Expected a parameter number after $", start, 1);
    }
    switch (code) {
      case 45: {
        // - , -- , -> , ->>
        const next = sql.charCodeAt(index + 1);
        if (next === 45) {
          // E161: a simple comment runs to the end of the line. PostgreSQL's scanner ends it at a
          // line feed or a carriage return (scan.l `newline [\n\r]`); next/ reads it so (it
          // compiles under `compileWithDeclaredTypes`). 0.x ends it at a line feed only, so the
          // view, CHECK, generated-column and trigger texts a 0.x database stored read as they did.
          index += 2;
          while (
            index < len &&
            sql.charCodeAt(index) !== 10 &&
            (sql.charCodeAt(index) !== 13 || !recordDeclaredTypes)
          ) {
            index += 1;
          }
          index += 1;
          continue;
        }
        if (next === 62) {
          if (sql.charCodeAt(index + 2) === 62) {
            push({ kind: "operator", text: "->>", start: index, end: index + 3 });
            index += 3;
          } else {
            push({ kind: "operator", text: "->", start: index, end: index + 2 });
            index += 2;
          }
          continue;
        }
        push({ kind: "operator", text: "-", start: index, end: index + 1 });
        index += 1;
        continue;
      }
      case 47: {
        // / , /* ... */
        if (sql.charCodeAt(index + 1) === 42) {
          // T351: bracketed comments, nested as PostgreSQL nests them (`/* a /* b */ c */` is one).
          const start = index;
          let depth = 0;
          while (index < len) {
            const c0 = sql.charCodeAt(index);
            const c1 = sql.charCodeAt(index + 1);
            if (c0 === 47 && c1 === 42) {
              depth += 1;
              index += 2;
            } else if (c0 === 42 && c1 === 47) {
              depth -= 1;
              index += 2;
              if (depth === 0) break;
            } else {
              index += 1;
            }
          }
          if (depth !== 0) {
            throw new SqlCompileError("Unterminated comment", start, len - start);
          }
          continue;
        }
        push({ kind: "operator", text: "/", start: index, end: index + 1 });
        index += 1;
        continue;
      }
      case 59:
        // Statement separators lex normally; the routers reject them everywhere except inside
        // a CREATE TRIGGER body, which is the one multi-statement construct.
        push({ kind: "punctuation", text: ";", start: index, end: index + 1 });
        index += 1;
        continue;
      case 40:
        push({ kind: "punctuation", text: "(", start: index, end: index + 1 });
        index += 1;
        continue;
      case 41:
        push({ kind: "punctuation", text: ")", start: index, end: index + 1 });
        index += 1;
        continue;
      case 91:
        push({ kind: "punctuation", text: "[", start: index, end: index + 1 });
        index += 1;
        continue;
      case 93:
        push({ kind: "punctuation", text: "]", start: index, end: index + 1 });
        index += 1;
        continue;
      case 44:
        push({ kind: "punctuation", text: ",", start: index, end: index + 1 });
        index += 1;
        continue;
      case 46:
        push({ kind: "punctuation", text: ".", start: index, end: index + 1 });
        index += 1;
        continue;
      case 43:
        push({ kind: "operator", text: "+", start: index, end: index + 1 });
        index += 1;
        continue;
      case 42:
        push({ kind: "operator", text: "*", start: index, end: index + 1 });
        index += 1;
        continue;
      case 37:
        push({ kind: "operator", text: "%", start: index, end: index + 1 });
        index += 1;
        continue;
      case 61:
        push({ kind: "operator", text: "=", start: index, end: index + 1 });
        index += 1;
        continue;
      case 94:
        push({ kind: "operator", text: "^", start: index, end: index + 1 });
        index += 1;
        continue;
      case 62:
        if (sql.charCodeAt(index + 1) === 61) {
          push({ kind: "operator", text: ">=", start: index, end: index + 2 });
          index += 2;
        } else {
          push({ kind: "operator", text: ">", start: index, end: index + 1 });
          index += 1;
        }
        continue;
      case 60: {
        const next = sql.charCodeAt(index + 1);
        if (next === 61) {
          push({ kind: "operator", text: "<=", start: index, end: index + 2 });
          index += 2;
        } else if (next === 62) {
          push({ kind: "operator", text: "<>", start: index, end: index + 2 });
          index += 2;
        } else if (recordDeclaredTypes && next === 64) {
          push({ kind: "operator", text: "<@", start: index, end: index + 2 });
          index += 2;
        } else {
          push({ kind: "operator", text: "<", start: index, end: index + 1 });
          index += 1;
        }
        continue;
      }
      case 33: {
        // != , !~ , !~* , !~~ , !~~*
        const next = sql.charCodeAt(index + 1);
        if (next === 61) {
          push({ kind: "operator", text: "!=", start: index, end: index + 2 });
          index += 2;
          continue;
        }
        if (next === 126) {
          const third = sql.charCodeAt(index + 2);
          if (third === 126) {
            if (sql.charCodeAt(index + 3) === 42) {
              push({ kind: "operator", text: "!~~*", start: index, end: index + 4 });
              index += 4;
            } else {
              push({ kind: "operator", text: "!~~", start: index, end: index + 3 });
              index += 3;
            }
          } else if (third === 42) {
            push({ kind: "operator", text: "!~*", start: index, end: index + 3 });
            index += 3;
          } else {
            push({ kind: "operator", text: "!~", start: index, end: index + 2 });
            index += 2;
          }
          continue;
        }
        break;
      }
      case 35: // #> , #>>
      case 64: {
        // @>
        if (!recordDeclaredTypes || sql.charCodeAt(index + 1) !== 62) break;
        const text = code === 64 ? "@>" : sql.charCodeAt(index + 2) === 62 ? "#>>" : "#>";
        push({ kind: "operator", text, start: index, end: index + text.length });
        index += text.length;
        continue;
      }
      case 126: {
        // ~ , ~* , ~~ , ~~*
        const next = sql.charCodeAt(index + 1);
        if (next === 126) {
          if (sql.charCodeAt(index + 2) === 42) {
            push({ kind: "operator", text: "~~*", start: index, end: index + 3 });
            index += 3;
          } else {
            push({ kind: "operator", text: "~~", start: index, end: index + 2 });
            index += 2;
          }
        } else if (next === 42) {
          push({ kind: "operator", text: "~*", start: index, end: index + 2 });
          index += 2;
        } else {
          push({ kind: "operator", text: "~", start: index, end: index + 1 });
          index += 1;
        }
        continue;
      }
      case 124:
        if (sql.charCodeAt(index + 1) === 124) {
          push({ kind: "operator", text: "||", start: index, end: index + 2 });
          index += 2;
          continue;
        }
        break;
      case 58:
        if (sql.charCodeAt(index + 1) === 58) {
          // PostgreSQL's postfix cast, `expression::type`.
          push({ kind: "operator", text: "::", start: index, end: index + 2 });
          index += 2;
          continue;
        }
        break;
      default:
        break;
    }
    const character = sql[index] ?? "";
    // PostgreSQL's scanner has no token with these; the others are its operators and names.
    if (character < " " || "\\{}\u007f".includes(character))
      throw new SqlCompileError(`syntax error at or near "${character}"`, index, 1);
    throw new SqlCompileError(`Unsupported SQL character: ${character}`, index, 1);
  }
  tokens.push({ kind: "eof", text: "", start: len, end: len });
  return hasUnicodeStrings ? decodeUnicodeStrings(tokens) : tokens;
}

/**
 * The tokens with each `U&'…'` string decoded (next/ only): with the character its
 * `UESCAPE '…'` clause names, which the clause's two tokens then leave the stream, else `\`.
 */
function decodeUnicodeStrings(tokens: readonly Token[]): Token[] {
  const out: Token[] = [];
  let skip = 0;
  for (const [index, token] of tokens.entries()) {
    if (skip > 0) {
      skip -= 1;
      continue;
    }
    if (!token.unicode) {
      out.push(token);
      continue;
    }
    let escape = "\\";
    let end = token.end;
    const clause = tokens[index + 1];
    if (
      clause?.kind === "identifier" &&
      !clause.quoted &&
      clause.text.toLowerCase() === "uescape"
    ) {
      const named = tokens[index + 2];
      if (named?.kind !== "string" || named.unicode)
        throw new EscapeStringError(
          "UESCAPE must be followed by a simple string literal",
          "42601",
          named?.start ?? clause.end,
          Math.max(1, (named?.end ?? clause.end) - (named?.start ?? clause.end)),
        );
      if (!isUnicodeEscapeCharacter(named.text))
        throw new EscapeStringError(
          "invalid Unicode escape character",
          "42601",
          named.start,
          named.end - named.start,
        );
      escape = named.text;
      end = named.end;
      skip = 2;
    }
    out.push({
      kind: "string",
      text: decodeUnicodeString(token.text, escape, token.start),
      start: token.start,
      end,
    });
  }
  return out;
}

function validateSqlSource(sql: string): void {
  if (typeof sql !== "string") throw new TypeError("SQL must be a string");
  if (sql.length > MAX_SQL_TEXT_CHARACTERS) {
    throw new RangeError(`SQL text cannot exceed ${String(MAX_SQL_TEXT_CHARACTERS)} characters`);
  }
  assertWellFormedString(sql, "SQL text");
}
