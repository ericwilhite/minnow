/* eslint-disable no-restricted-imports -- Node-only completeness scan inspects source files; never shipped. */
/**
 * SQL errors raised inside the owner cross a real `MessageChannel` and arrive on the client as
 * their own classes: `instanceof MinnowError` and `instanceof` the specific class both hold, and
 * `code` and `sqlState` (PostgreSQL's SQLSTATE for the condition) are preserved.
 *
 * Also enforces registry completeness: every `MINNOW_*`-coded error class in `next/` must be
 * either registered in `defaultErrorRegistry` or explicitly listed as an internal-only class,
 * and even unregistered `MINNOW_*` errors cross the wire as `instanceof MinnowError`.
 */
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowError } from "../../minnow-error.js";
import {
  CheckViolationError,
  NotNullViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import { SequenceExhaustedError } from "../access/write-path.js";
import { IndexKeyLimitError } from "../errors.js";
import {
  CannotConvertError,
  CardinalityError,
  DivisionByZeroError,
  NumericOutOfRangeError,
  ParameterBindError,
} from "../exec/errors.js";
import { PlanningError } from "../planning-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  ClientClosedError,
  fromWireError,
  ownerErrorRegistry,
  sqlErrorRegistry,
  toWireError,
} from "../owner/errors.js";
import { defaultErrorRegistry } from "../owner/error-registry.test-support.js";
import { openOwner, type Owner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { Param } from "../owner/api.js";

interface Case {
  readonly name: string;
  readonly sql: string;
  readonly params?: readonly Param[];
  readonly write?: boolean;
  readonly type: abstract new (...args: never[]) => Error;
  readonly code: string;
  /** PostgreSQL's SQLSTATE for the condition (Appendix A, "PostgreSQL Error Codes"), when defined. */
  readonly sqlState?: string;
}

const CASES: readonly Case[] = [
  {
    name: "division by zero",
    sql: "SELECT 1 / 0 AS q",
    type: DivisionByZeroError,
    code: "MINNOW_DIVISION_BY_ZERO",
    sqlState: "22012",
  },
  {
    name: "integer overflow",
    sql: "SELECT 2147483647::integer + 1 AS q",
    type: NumericOutOfRangeError,
    code: "MINNOW_NUMERIC_OUT_OF_RANGE",
    sqlState: "22003",
  },
  {
    name: "scalar subquery returning two rows",
    sql: "SELECT (SELECT id FROM t) AS q",
    type: CardinalityError,
    code: "MINNOW_CARDINALITY",
    sqlState: "21000",
  },
  {
    name: "NaN to integer",
    sql: "SELECT 'NaN'::numeric::integer AS q",
    type: CannotConvertError,
    code: "MINNOW_CANNOT_CONVERT",
    sqlState: "0A000",
  },
  {
    name: "parameter that does not fit its slot",
    sql: "SELECT id FROM t WHERE id = $1",
    params: [2 ** 40],
    type: ParameterBindError,
    code: "MINNOW_PARAMETER_BIND",
    sqlState: "22003",
  },
  {
    name: "unknown column",
    sql: "SELECT missing FROM t",
    type: PlanningError,
    code: "MINNOW_PLANNING",
    sqlState: "42703",
  },
  {
    name: "duplicate primary key",
    sql: "INSERT INTO t (id, label) VALUES (1, 'again')",
    write: true,
    type: UniqueViolationError,
    code: "MINNOW_UNIQUE_VIOLATION",
    sqlState: "23505",
  },
  {
    name: "NULL into a NOT NULL column",
    sql: "INSERT INTO t (id, label) VALUES (9, NULL)",
    write: true,
    type: NotNullViolationError,
    code: "MINNOW_NOT_NULL_VIOLATION",
    sqlState: "23502",
  },
  {
    name: "CHECK constraint",
    sql: "INSERT INTO t (id, label) VALUES (-1, 'negative')",
    write: true,
    type: CheckViolationError,
    code: "MINNOW_CHECK_VIOLATION",
    sqlState: "23514",
  },
  {
    name: "sequence exhausted past MAXVALUE",
    sql: "SELECT nextval('bounded_seq') AS v",
    write: true,
    type: SequenceExhaustedError,
    code: "MINNOW_SEQUENCE_EXHAUSTED",
    sqlState: "2200H",
  },
  {
    name: "oversized primary key value",
    sql: "INSERT INTO wide_pk (id) VALUES ($1)",
    params: ["x".repeat(20_000)],
    write: true,
    type: IndexKeyLimitError,
    code: "MINNOW_INDEX_KEY_TOO_LONG",
    sqlState: "54000",
  },
];

/**
 * Internal engine, governor, storage-contract, and test-invariant error classes with `MINNOW_*`
 * codes that are intentionally NOT bundled into the thin browser client's wire registry. If any
 * ever crosses the owner port, `fromWireError` still rebuilds it onto `MinnowError.prototype` so
 * `error instanceof MinnowError` holds and `name`/`code`/`sqlState` stay intact.
 */
const INTERNAL_ONLY_MINNOW_ERRORS = new Set([
  "AmbiguousResultColumnError", // Client-side only (Result.rows / Result.column); never crosses wire.
  "UnsafeIntegerError", // Raised where a Result is decoded, in the page.
  "LegacyDatabaseInUseError", // Raised by deleteLegacyDatabase, which no owner runs.
  "CachedBytesWrittenError",
  "CatalogChangeError",
  "ExtentSinkError",
  "FrameBufferError",
  "GovernorCallbackError",
  "GovernorStallError",
  "GrantClosedError",
  "GrowthObserverReentryError",
  "HolderChainInvariantError",
  "IndexCorruptionError",
  "IndexKeyTooLongError",
  "IndexUnavailableError",
  "KeyDeltaInvariantError",
  "KnotCacheInvariantError",
  "LoanBackedReleaseError",
  "LogExhaustedError",
  "MalformedArrayError",
  "MemoDeclinedError",
  "MemtableMemoryError",
  "MetadataAllocationTooLargeError",
  "NativeWriteStepChangedError",
  "OwnerFigureContractError",
  "OwnerPlacementRequiredError",
  "OwnershipLostError",
  "PageBudgetError",
  "PageCorruptionError",
  "ParseBudgetError",
  "ProtocolError",
  "ReadDeniedError",
  "ReadStepBoundaryError",
  "ReaderClosedError",
  "ReleaseUnsettledError",
  "RetirementClosedError",
  "RetrySpinError",
  "RuleCompileError",
  "SnapshotReleasedError",
  "SpillClosedError",
  "SpillCorruptionError",
  "StaleKnotLedgerError",
  "StalePinFigureError",
  "StoreClosedError",
  "StructuredValueCorruptionError",
  "TransactionStateError",
  "TranslationReentryError",
  "UnindexableTypeError",
  "UnknownTableError",
  "UnsupportedPageLayoutError",
  "Utf8CapacityError",
  "ValueNotLoadedError",
  "ValueTooLargeError",
  "WriteOwnerConflictError",
  "WritePathClosedError",
  "WritePathInvariantError",
  "WriterInventoryRequiredError",
]);

function walkTs(dir: string): string[] {
  const out: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const full = join(dir, entry.name);
    if (entry.isDirectory()) out.push(...walkTs(full));
    else if (
      full.endsWith(".ts") &&
      !full.endsWith(".test.ts") &&
      !full.endsWith(".d.ts") &&
      !full.includes("/testing/")
    )
      out.push(full);
  }
  return out;
}

describe("SQL errors crossing the owner port", () => {
  let owner: Owner;
  let channel: MessageChannel;
  let client: MinnowDatabaseClient;

  beforeAll(async () => {
    owner = await openOwner({ backend: new MemoryBackend() });
    channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    client = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      close: async () => {
        channel.port1.close();
        channel.port2.close();
      },
    });
    await client.execute(
      "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT NOT NULL, CHECK (id > 0))",
    );
    await client.execute("INSERT INTO t (id, label) VALUES (1, 'one'), (2, 'two')");
    await client.execute("CREATE SEQUENCE bounded_seq START 1 MINVALUE 1 MAXVALUE 2 NO CYCLE");
    await client.execute("SELECT nextval('bounded_seq')");
    await client.execute("SELECT nextval('bounded_seq')");
    await client.execute("CREATE TABLE wide_pk (id TEXT PRIMARY KEY)");
  });

  afterAll(async () => {
    await client.close();
    await owner.close();
  });

  for (const testCase of CASES) {
    it(`${testCase.name}: ${testCase.type.name} ${testCase.sqlState ?? testCase.code}`, async () => {
      const run = testCase.write === true ? client.execute.bind(client) : client.query.bind(client);
      const error = await run(testCase.sql, testCase.params).then(
        () => {
          throw new Error(`${testCase.sql} succeeded`);
        },
        (caught: unknown) => caught,
      );
      expect(error).toBeInstanceOf(testCase.type);
      expect(error).toBeInstanceOf(MinnowError);
      expect(error instanceof MinnowError).toBe(true);
      // Rebuilt from the client's registry on the class's own prototype, not the owner's object.
      expect(Object.getPrototypeOf(error)).toBe(testCase.type.prototype);
      expect(error).toMatchObject({
        name: testCase.type.name,
        code: testCase.code,
        ...(testCase.sqlState === undefined ? {} : { sqlState: testCase.sqlState }),
      });
    });
  }

  it("keeps the client healthy after every refusal", async () => {
    expect((await client.query("SELECT count(*) AS n FROM t")).rows()).toEqual([{ n: 2 }]);
  });

  it("rehydrates unregistered MINNOW_* wire errors as MinnowError instances", () => {
    const internal = Object.assign(new Error("internal invariant"), {
      name: "WritePathInvariantError",
      code: "MINNOW_WRITE_PATH_INVARIANT",
      sqlState: "XX000",
    });
    const rebuilt = fromWireError(toWireError(internal), defaultErrorRegistry);
    expect(rebuilt).toBeInstanceOf(MinnowError);
    expect(rebuilt).toMatchObject({
      name: "WritePathInvariantError",
      code: "MINNOW_WRITE_PATH_INVARIANT",
      sqlState: "XX000",
      message: "internal invariant",
    });
  });

  it("accounts for every MINNOW_*-coded error class in next/ against the wire registry", () => {
    const nextDir = join(import.meta.dirname, "..");
    const discovered = new Set<string>();
    const classRe =
      /class\s+(\w+Error)\s+extends\s+[\w.]+(?:\s+implements\s+[^{]+)?\s*\{([\s\S]*?)^\}/gm;
    for (const file of walkTs(nextDir)) {
      const source = readFileSync(file, "utf8");
      let match: RegExpExecArray | null;
      while ((match = classRe.exec(source)) !== null) {
        const [, name, body] = match;
        if (
          name !== undefined &&
          body !== undefined &&
          (/code(?:\s*:\s*string)?\s*=\s*"MINNOW_/.test(body) || /super\([^)]*"MINNOW_/.test(body))
        )
          discovered.add(name);
      }
    }
    expect(discovered.size).toBeGreaterThan(50);
    const unaccounted = [...discovered].filter(
      (name) => !defaultErrorRegistry.has(name) && !INTERNAL_ONLY_MINNOW_ERRORS.has(name),
    );
    expect(unaccounted, "Every MINNOW_* error must be registered or allowlisted").toEqual([]);
    // Stale allowlist entries fail too, so removing/registering a class keeps the list honest.
    const stale = [...INTERNAL_ONLY_MINNOW_ERRORS].filter(
      (name) => defaultErrorRegistry.has(name) || !discovered.has(name),
    );
    expect(stale, "Stale or duplicate entries in INTERNAL_ONLY_MINNOW_ERRORS").toEqual([]);
  });

  // Behavioral, not by name: an instance of each registered class crosses `toWireError` /
  // `fromWireError` and comes back on that very class, under every class it extends. A registry
  // entry naming one class but holding another (a subclass registered as its base) fails here.
  describe.each([
    ["ownerErrorRegistry", ownerErrorRegistry],
    ["sqlErrorRegistry", sqlErrorRegistry],
  ] as const)(
    "every %s entry round-trips under its own class and superclasses",
    (_label, registry) => {
      it.each([...registry.keys()])("%s", (name) => {
        const ctor = registry.get(name);
        if (ctor === undefined) throw new Error(`${name} is not registered`);
        // The key is the class's own name: the entry holds exactly the class it names.
        expect(ctor.name).toBe(name);
        // An instance of the class as the owner would hold it (fields set, constructor not run:
        // every constructor takes different arguments).
        const original = Object.assign(Object.create(ctor.prototype as object) as Error, {
          message: `${name} crossed`,
          code: "MINNOW_TEST_CROSSING",
          detailValue: 7,
        });
        Object.defineProperty(original, "name", {
          value: name,
          writable: true,
          configurable: true,
        });
        const rebuilt = fromWireError(structuredClone(toWireError(original)), defaultErrorRegistry);
        expect(Object.getPrototypeOf(rebuilt)).toBe(ctor.prototype);
        expect(rebuilt).toBeInstanceOf(ctor);
        expect(rebuilt).toBeInstanceOf(Error);
        expect(rebuilt instanceof MinnowError).toBe(true);
        // Every superclass up to Error holds as well (DurableFormatError for the format refusals,
        // RangeError for MemoryAdmissionError, and so on).
        const superclasses: string[] = [];
        for (
          let proto = Object.getPrototypeOf(ctor.prototype) as object | null;
          proto !== null && proto !== Object.prototype;
          proto = Object.getPrototypeOf(proto) as object | null
        ) {
          const superclass = (proto as { constructor: new (...args: never[]) => Error })
            .constructor;
          expect(rebuilt).toBeInstanceOf(superclass);
          superclasses.push(superclass.name);
        }
        expect(superclasses).toContain("Error");
        expect(rebuilt).toMatchObject({
          name,
          message: `${name} crossed`,
          code: "MINNOW_TEST_CROSSING",
          detailValue: 7,
        });
      });
    },
  );

  it("recognises client-side Minnow errors and rejects foreign ones", () => {
    expect(new ClientClosedError()).toBeInstanceOf(MinnowError);
    expect(new TypeError("plain")).not.toBeInstanceOf(MinnowError);
    expect(Object.assign(new Error("lookalike"), { code: "MINNOW_X" })).not.toBeInstanceOf(
      MinnowError,
    );
    expect((null as unknown) instanceof MinnowError).toBe(false);
    // Subclasses keep ordinary prototype-chain instanceof.
    expect(new ClientClosedError()).not.toBeInstanceOf(DivisionByZeroError);
  });
});
