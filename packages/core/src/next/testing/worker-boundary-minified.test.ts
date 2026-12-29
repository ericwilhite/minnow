/* eslint-disable no-restricted-imports -- Node-only test bundles and imports minified client via esbuild; never shipped. */
/**
 * Error identity across the 1.0 worker/owner wire boundary must not depend on class names
 * surviving the application's bundler. The client error registry and `classifyError` are bundled
 * and minified with esbuild — class identifiers become 1-2 character symbols while the literal
 * `name` each error stamps on its instances stays — and every error class exported from the
 * public 1.0 barrels is round-tripped through `toWireError` -> `structuredClone` -> minified
 * `fromWireError`: it must arrive with the bundle's own prototype, its cloneable own fields, and
 * the same classification the unminified module gives. A second test checks that every error
 * class exported by the public 1.0 barrels is accounted for, so a new class cannot ship
 * unregistered.
 */
import { build } from "esbuild";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import * as rootBarrel from "../owner/entries/index.js";
import * as clientBarrel from "../owner/entries/client.js";
import * as liveBarrel from "../owner/entries/live.js";
import * as snapshotsBarrel from "../owner/entries/snapshots.js";
import { classifyError } from "../owner/classify-error.js";
import { fromWireError, toWireError, type ErrorRegistry } from "../owner/errors.js";
import { defaultErrorRegistry } from "../owner/error-registry.test-support.js";

type ErrorFactory = () => Error;

/** Exported error classes that are abstract bases or local-only (never serialized across wire). */
const NON_WIRE_EXPORTED_ERRORS = new Set<string>(["MinnowError", "AmbiguousResultColumnError"]);

/** One instance of every wire-crossable error class exported by the 1.0 public barrels. */
const factories: Record<string, ErrorFactory> = {
  BatchTooLargeError: () => new clientBarrel.BatchTooLargeError(10, 5),
  CancelledError: () => new clientBarrel.CancelledError(),
  CannotConvertError: () => new clientBarrel.CannotConvertError(1, "integer"),
  CardinalityError: () => new clientBarrel.CardinalityError(),
  CardinalityViolationError: () => new clientBarrel.CardinalityViolationError(1, 2),
  CheckViolationError: () => new clientBarrel.CheckViolationError(1, 2, 0),
  ClientClosedError: () => new clientBarrel.ClientClosedError(),
  ClosedSetViolationError: () => new clientBarrel.ClosedSetViolationError(1, 2, 0),
  CommittedWithoutResultError: () => new clientBarrel.CommittedWithoutResultError({ orders: 1 }),
  ConnectionRefusedError: () => new clientBarrel.ConnectionRefusedError("steppingDown", 2),
  DatabaseIdentityExhaustedError: () => new clientBarrel.DatabaseIdentityExhaustedError(),
  DatabaseReplacedError: () => new clientBarrel.DatabaseReplacedError(),
  DatetimeOverflowError: () => new clientBarrel.DatetimeOverflowError("overflow"),
  DatetimeSyntaxError: () => new clientBarrel.DatetimeSyntaxError("date", "bad"),
  DivisionByZeroError: () => new clientBarrel.DivisionByZeroError(),
  DurableFormatError: () => new clientBarrel.DurableFormatError("newer format"),
  ExecutionError: () => new clientBarrel.ExecutionError("boom", "MINNOW_EXECUTION", "22000"),
  ForeignKeyViolationError: () =>
    new clientBarrel.ForeignKeyViolationError(1, 2, "missingParent", new Uint8Array([1])),
  ImportNotPublishedError: () => new clientBarrel.ImportNotPublishedError(),
  ImportOutcomeUnknownError: () => new clientBarrel.ImportOutcomeUnknownError(),
  ImportPublishedError: () => new clientBarrel.ImportPublishedError("reopen failed"),
  InFailedTransactionError: () => new clientBarrel.InFailedTransactionError(),
  IndexKeyLimitError: () => new clientBarrel.IndexKeyLimitError(1, 3000, 2712),
  InvalidStoreNameError: () => new clientBarrel.InvalidStoreNameError(),
  LegacyDataError: () => new clientBarrel.LegacyDataError("indexeddb", "app"),
  LegacySnapshotError: () => new clientBarrel.LegacySnapshotError(),
  LogCorruptionError: () => new clientBarrel.LogCorruptionError("bad crc"),
  ManifestCorruptionError: () => new clientBarrel.ManifestCorruptionError("bad root"),
  MemoryAdmissionError: () => new clientBarrel.MemoryAdmissionError("sort", 1024, 512),
  MissingKeyError: () => new clientBarrel.MissingKeyError("orders", 7, "from"),
  NoActiveTransactionError: () => new clientBarrel.NoActiveTransactionError("SAVEPOINT"),
  NotNullViolationError: () => new clientBarrel.NotNullViolationError(1, 2, 0),
  NumericOutOfRangeError: () => new clientBarrel.NumericOutOfRangeError("overflow"),
  OriginPersistenceRequiredError: () => new clientBarrel.OriginPersistenceRequiredError("denied"),
  OutcomeUnknownError: () => new clientBarrel.OutcomeUnknownError("unresponsive"),
  OwnerUnreachableError: () =>
    new clientBarrel.OwnerUnreachableError("offline", { sequence: 3, effect: "unknown" }),
  OwnerUnresponsiveError: () => new clientBarrel.OwnerUnresponsiveError(5_000),
  ParameterBindError: () => new clientBarrel.ParameterBindError("missing $1", 0),
  PlanStaleError: () => new clientBarrel.PlanStaleError(1, 2),
  PlanningError: () => new clientBarrel.PlanningError("column does not exist", "42703"),
  QueryCancelledError: () => new clientBarrel.QueryCancelledError(),
  ReadOnlyTransactionError: () => new clientBarrel.ReadOnlyTransactionError("INSERT"),
  RecordedFailureError: () => new clientBarrel.RecordedFailureError("MINNOW_UNIQUE_VIOLATION"),
  RequestExpiredError: () => new clientBarrel.RequestExpiredError(4, 90_000),
  RestrictViolationError: () => new clientBarrel.RestrictViolationError(1, 2, new Uint8Array([2])),
  SavepointNotFoundError: () => new clientBarrel.SavepointNotFoundError("sp1"),
  SequenceExhaustedError: () => new clientBarrel.SequenceExhaustedError(4),
  SequenceStateError: () => new clientBarrel.SequenceStateError("currval", 1),
  SessionLostError: () => new clientBarrel.SessionLostError("transaction", 2, "unknown"),
  SnapshotBudgetError: () => new clientBarrel.SnapshotBudgetError(1024),
  SnapshotFormatError: () => new clientBarrel.SnapshotFormatError("bad archive"),
  SnapshotHandleError: () => new clientBarrel.SnapshotHandleError("closed"),
  SnapshotScopeError: () => new clientBarrel.SnapshotScopeError("scope"),
  SnapshotSourceChangedError: () => new clientBarrel.SnapshotSourceChangedError(),
  SnapshotVersionError: () => new clientBarrel.SnapshotVersionError(2, 1),
  SpaceFailedError: () => new clientBarrel.SpaceFailedError(),
  SpillQuotaError: () => new clientBarrel.SpillQuotaError(),
  StatementWithoutResultError: () => new clientBarrel.StatementWithoutResultError({ orders: 1 }),
  StoreConflictError: () => new clientBarrel.StoreConflictError("app"),
  StoreCorruptionError: () => new clientBarrel.StoreCorruptionError(),
  StoreLockedError: () => new clientBarrel.StoreLockedError("app", 5000),
  StorageUnresponsiveError: () => new clientBarrel.StorageUnresponsiveError(30_000, "none"),
  StoreQuotaError: () => new clientBarrel.StoreQuotaError(),
  SupersededError: () => new clientBarrel.SupersededError("storedFormat"),
  TransactionIdleTimeoutError: () => new clientBarrel.TransactionIdleTimeoutError(30_000),
  TransactionModeError: () => new clientBarrel.TransactionModeError("cannot change mode"),
  UniqueViolationError: () => new clientBarrel.UniqueViolationError(1, 2, new Uint8Array([3])),
  UnsupportedCatalogError: () => new clientBarrel.UnsupportedCatalogError("v2"),
  UnsupportedEncodingError: () => new clientBarrel.UnsupportedEncodingError("run", 9, [1, 2]),
  UnsupportedPlanError: () => new clientBarrel.UnsupportedPlanError("feature"),
  WritePathFailedError: () => new clientBarrel.WritePathFailedError(),
};

function exportedErrorClasses(module: Record<string, unknown>): string[] {
  return Object.entries(module)
    .filter(([, value]) => typeof value === "function" && value.prototype instanceof Error)
    .map(([name]) => name);
}

interface MinifiedModule {
  fromWireError: typeof fromWireError;
  defaultErrorRegistry: ErrorRegistry;
  classifyError: typeof classifyError;
  classes: Record<string, new (...args: never[]) => Error>;
}

let directory: string;
let minified: MinifiedModule;

beforeAll(async () => {
  directory = mkdtempSync(join(tmpdir(), "minnow-1x-minified-client-"));
  const entry = join(directory, "entry.ts");
  const names = Object.keys(factories).sort();
  writeFileSync(
    entry,
    [
      `export { fromWireError } from ${JSON.stringify(new URL("../owner/errors.ts", import.meta.url).pathname)};`,
      `export { defaultErrorRegistry } from ${JSON.stringify(new URL("../owner/error-registry.test-support.ts", import.meta.url).pathname)};`,
      `export { classifyError } from ${JSON.stringify(new URL("../owner/classify-error.ts", import.meta.url).pathname)};`,
      `import * as client from ${JSON.stringify(new URL("../owner/entries/client.ts", import.meta.url).pathname)};`,
      `export const classes = { ${names.map((name) => `${name}: client.${name}`).join(", ")} };`,
    ].join("\n"),
  );
  const outfile = join(directory, "client.min.mjs");
  await build({
    entryPoints: [entry],
    bundle: true,
    minify: true,
    format: "esm",
    platform: "neutral",
    target: "es2022",
    outfile,
    logLevel: "silent",
  });
  minified = (await import(pathToFileURL(outfile).href)) as MinifiedModule;
}, 60_000);

afterAll(() => {
  rmSync(directory, { recursive: true, force: true });
});

describe("1.0 minified client rehydrates every exported error by its literal name", () => {
  it("minification mangled the class identifiers", () => {
    const identifiers = Object.values(minified.classes).map((constructor) => constructor.name);
    expect(identifiers.some((identifier) => identifier.length <= 2)).toBe(true);
  });

  it("every wire-crossable error class exported by public 1.0 barrels is registered and tested", () => {
    const exported = new Set([
      ...exportedErrorClasses(rootBarrel),
      ...exportedErrorClasses(clientBarrel),
      ...exportedErrorClasses(liveBarrel),
      ...exportedErrorClasses(snapshotsBarrel),
    ]);
    for (const nonWire of NON_WIRE_EXPORTED_ERRORS) exported.delete(nonWire);
    expect([...exported].sort()).toEqual(Object.keys(factories).sort());
    expect([...defaultErrorRegistry.keys()].sort()).toEqual(Object.keys(factories).sort());
  });

  for (const [name, make] of Object.entries(factories)) {
    it(`${name} crosses with the minified bundle's prototype, fields, and classification`, () => {
      const original = make();
      const wire = structuredClone(toWireError(original));
      const rehydrated = minified.fromWireError(wire, minified.defaultErrorRegistry);
      expect(rehydrated, name).toBeInstanceOf(Error);
      expect(rehydrated.name).toBe(name);
      expect(rehydrated, `${name} prototype`).toBeInstanceOf(minified.classes[name] as never);
      for (const key of Object.keys(original)) {
        if (key === "name" || key === "cause" || key === "message" || key === "stack") continue;
        expect((rehydrated as unknown as Record<string, unknown>)[key], `${name}.${key}`).toEqual(
          (original as unknown as Record<string, unknown>)[key],
        );
      }
      expect(minified.classifyError(rehydrated)).toEqual(classifyError(original));
    });
  }
});

describe("1.0 classifyError recognises every error by name/code when its prototype is foreign", () => {
  for (const [name, make] of Object.entries(factories)) {
    it(name, () => {
      const original = make();
      const foreign = new Error(original.message);
      Object.defineProperty(foreign, "name", {
        value: original.name,
        writable: true,
        configurable: true,
      });
      for (const key of Object.keys(original)) {
        if (key === "name") continue;
        Object.defineProperty(foreign, key, {
          value: (original as unknown as Record<string, unknown>)[key],
          writable: true,
          configurable: true,
          enumerable: true,
        });
      }
      if (original.cause !== undefined) {
        Object.defineProperty(foreign, "cause", { value: original.cause, configurable: true });
      }
      expect(Object.getPrototypeOf(foreign)).toBe(Error.prototype);
      expect(classifyError(foreign)).toEqual(classifyError(original));
    });
  }
});
