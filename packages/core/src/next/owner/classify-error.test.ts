import { describe, expect, it } from "vitest";
import {
  CheckViolationError,
  ForeignKeyViolationError,
  NotNullViolationError,
  RestrictViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import { DivisionByZeroError, QueryCancelledError } from "../exec/errors.js";
import { ExpressionMemoryError } from "../exec/kernels/vectors.js";
import { PlanningError } from "../lower/errors.js";
import { UnsupportedCatalogError } from "../access/catalog-capabilities.js";
import { SequenceExhaustedError } from "../access/write-path.js";
import { IndexKeyLimitError } from "../errors.js";
import { PlanStaleError } from "../exec/errors.js";
import { UnsupportedEncodingError } from "../format/encoding.js";
import { Governor, ValueTooLargeError } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { UnsupportedPageLayoutError } from "../page/format.js";
import { PageBudgetError } from "../page/reader.js";
import { DatetimeSyntaxError } from "../temporal.js";
import {
  LegacySnapshotError,
  SnapshotFormatError,
  SnapshotSourceChangedError,
  SnapshotVersionError,
} from "../snapshot-errors.js";
import { OwnershipLostError, StoreClosedError } from "../storage/contract.js";
import { ReadDeniedError } from "../storage/extents.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { classifyError, type ErrorClassification } from "./classify-error.js";
import { ProtocolClient } from "./client.js";
import { MinnowDatabase } from "./database.js";
import { openOwner } from "./native-boot.js";
import { decodeResult } from "./result.js";
import {
  CancelledError,
  ClientClosedError,
  CommittedWithoutResultError,
  ConnectionRefusedError,
  DatabaseReplacedError,
  DurableFormatError,
  ImportNotPublishedError,
  ImportOutcomeUnknownError,
  ImportPublishedError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  OriginPersistenceRequiredError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  RecordedFailureError,
  RequestExpiredError,
  SessionLostError,
  SpaceFailedError,
  SpillQuotaError,
  StatementWithoutResultError,
  StorageUnresponsiveError,
  StoreConflictError,
  StoreCorruptionError,
  StoreQuotaError,
  SupersededError,
  TransactionIdleTimeoutError,
  WritePathFailedError,
  fromWireError,
  ownerErrorRegistry,
  toWireError,
} from "./errors.js";
import { defaultErrorRegistry } from "./error-registry.test-support.js";
import { ProtocolError } from "./protocol.js";
import { publishedUnopened } from "./snapshot-import-outcome.js";
import { MinnowError } from "../../minnow-error.js";
import { SqlCompileError } from "../../engine/errors.js";

function wireRoundTrip(error: Error): Error {
  return fromWireError(toWireError(error), ownerErrorRegistry);
}

describe("1.0 classifyError()", () => {
  it("classifies safety-critical unknown-outcome errors with mayHavePublished: true and retryable: false", () => {
    const cases: Array<[string, Error, Partial<ErrorClassification>]> = [
      [
        "OutcomeUnknownError (unresponsive)",
        new OutcomeUnknownError("unresponsive"),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
      [
        "OutcomeUnknownError (expired)",
        new OutcomeUnknownError("expired"),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: true,
          sqlState: null,
        },
      ],
      [
        "OutcomeUnknownError (closed)",
        new OutcomeUnknownError("closed", { cause: new ClientClosedError() }),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
      [
        "ImportOutcomeUnknownError",
        new ImportOutcomeUnknownError(),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: "40003",
        },
      ],
      [
        "CommittedWithoutResultError",
        new CommittedWithoutResultError({ orders: 1 }),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: true,
          sqlState: null,
        },
      ],
      [
        "StatementWithoutResultError",
        new StatementWithoutResultError({ orders: 1 }),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: true,
          sqlState: null,
        },
      ],
      [
        "RequestExpiredError",
        new RequestExpiredError(4, 90_000),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: true,
          sqlState: null,
        },
      ],
      [
        "SessionLostError (effect: unknown)",
        new SessionLostError("transaction", 2, "unknown"),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: true,
          sqlState: null,
        },
      ],
      [
        "OwnerUnreachableError (effect: unknown)",
        new OwnerUnreachableError("lost", { sequence: 5, effect: "unknown" }),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
      [
        "StorageUnresponsiveError (effect: unknown)",
        new StorageUnresponsiveError(30_000),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
      [
        "WritePathFailedError",
        new WritePathFailedError(),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
      [
        "SpaceFailedError",
        new SpaceFailedError(),
        {
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
          connectionUsable: false,
          sqlState: null,
        },
      ],
    ];

    for (const [label, err, expected] of cases) {
      expect(classifyError(err), label).toEqual(expected);
      expect(classifyError(wireRoundTrip(err)), `${label} (wire round-trip)`).toEqual(expected);
    }
  });

  it("distinguishes SessionLostError and OwnerUnreachableError effect: none from unknown", () => {
    const sessionNone = new SessionLostError("transaction", 1, "none");
    expect(classifyError(sessionNone)).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
    expect(classifyError(wireRoundTrip(sessionNone))).toEqual(classifyError(sessionNone));

    const unreachableNone = new OwnerUnreachableError("timeout", { effect: "none" });
    expect(classifyError(unreachableNone)).toEqual({
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(wireRoundTrip(unreachableNone))).toEqual(classifyError(unreachableNone));

    const silentNone = new StorageUnresponsiveError(30_000, "none");
    expect(classifyError(silentNone)).toEqual(classifyError(unreachableNone));
    expect(classifyError(wireRoundTrip(silentNone))).toEqual(classifyError(silentNone));

    // Real default constructor sets effect: "none"; missing or unexpected effect stays unknown-outcome.
    expect(classifyError(new OwnerUnreachableError("offline"))).toEqual({
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    for (const malformed of [
      { name: "OwnerUnreachableError" },
      { code: "MINNOW_OWNER_UNREACHABLE", effect: "unexpected" },
      { code: "MINNOW_STORAGE_UNRESPONSIVE" },
      { name: "SessionLostError" },
      { code: "MINNOW_SESSION_LOST", effect: "unexpected" },
    ]) {
      expect(classifyError(malformed)).toEqual({
        kind: "unknown-outcome",
        retryable: false,
        mayHavePublished: true,
        connectionUsable:
          malformed.name === "SessionLostError" || malformed.code === "MINNOW_SESSION_LOST",
        sqlState: null,
      });
    }
  });

  it("classifies connection-lost, superseded, locked, legacy-data, store-conflict, closed, quota, and corruption", () => {
    expect(classifyError(new OwnerUnresponsiveError(5000))).toEqual({
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new DatabaseReplacedError())).toEqual({
      kind: "connection-lost",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new OwnershipLostError(3))).toEqual({
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new ProtocolError("bad frame"))).toEqual({
      kind: "connection-lost",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new ConnectionRefusedError("steppingDown", 12))).toEqual({
      kind: "connection-lost",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new ConnectionRefusedError("superseded", 13))).toEqual({
      kind: "superseded",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new SupersededError("protocol"))).toEqual({
      kind: "superseded",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });

    // StoreLockedError matched by name or code (cross-realm compatible).
    expect(classifyError({ name: "StoreLockedError", message: "locked" })).toEqual({
      kind: "locked",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError({ name: "Error", code: "MINNOW_STORE_LOCKED" })).toEqual({
      kind: "locked",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });

    expect(classifyError(new LegacyDataError("indexeddb", "app"))).toEqual({
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });
    expect(classifyError(new LegacySnapshotError())).toEqual({
      kind: "legacy-data",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
    expect(classifyError(new StoreConflictError("app"))).toEqual({
      kind: "store-conflict",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });

    for (const err of [
      new StoreCorruptionError(),
      new LogCorruptionError("bad crc"),
      new ManifestCorruptionError("bad root"),
    ]) {
      expect(classifyError(err), err.name).toEqual({
        kind: "corruption",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState: null,
      });
    }
    // Newer/unsupported stored formats are never classified as corruption, so apps that wipe
    // corrupt databases do not destroy a healthy store written by a newer build (in-process and
    // across the worker port alike).
    const wiredCatalog = wireRoundTrip(new UnsupportedCatalogError("v2-feature"));
    // Its own class across the port, under DurableFormatError, never ManifestCorruptionError.
    expect(Object.getPrototypeOf(wiredCatalog)).toBe(UnsupportedCatalogError.prototype);
    expect(wiredCatalog).toBeInstanceOf(UnsupportedCatalogError);
    expect(wiredCatalog).toBeInstanceOf(DurableFormatError);
    expect(wiredCatalog).not.toBeInstanceOf(ManifestCorruptionError);
    expect(wiredCatalog).toMatchObject({
      name: "UnsupportedCatalogError",
      code: "MINNOW_CATALOG_UNSUPPORTED",
      feature: "v2-feature",
    });
    const encoding = new UnsupportedEncodingError("run", 9, [1, 2]);
    expect(encoding).toBeInstanceOf(DurableFormatError);
    expect(encoding).not.toBeInstanceOf(ManifestCorruptionError);
    const wiredEncoding = wireRoundTrip(encoding);
    expect(Object.getPrototypeOf(wiredEncoding)).toBe(UnsupportedEncodingError.prototype);
    expect(wiredEncoding).toBeInstanceOf(UnsupportedEncodingError);
    expect(wiredEncoding).toBeInstanceOf(DurableFormatError);
    expect(wiredEncoding).not.toBeInstanceOf(ManifestCorruptionError);
    expect(wiredEncoding).toMatchObject({
      name: "UnsupportedEncodingError",
      code: "MINNOW_UNSUPPORTED_ENCODING",
      format: "run",
      version: 9,
      supported: [1, 2],
      message: "Unknown run encoding 9; expected 1, 2",
    });
    for (const err of [
      new DurableFormatError("unsupported version"),
      new UnsupportedCatalogError("v2-feature"),
      wiredCatalog,
      encoding,
      wiredEncoding,
    ]) {
      expect(err).toBeInstanceOf(DurableFormatError);
      expect(classifyError(err), err.name).toEqual({
        kind: "unsupported-format",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState: null,
      });
    }
    expect(classifyError(new SnapshotFormatError("bad archive"))).toEqual({
      kind: "corruption",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
    // A newer snapshot leaves the database and connection untouched and classifies as
    // unsupported-format (never corruption), under its own name and code across the worker port.
    const newer = wireRoundTrip(new SnapshotVersionError(2, 1));
    expect(newer).toBeInstanceOf(SnapshotVersionError);
    expect(newer).toMatchObject({ code: "MINNOW_SNAPSHOT_VERSION", version: 2, codecSet: 1 });
    for (const err of [new SnapshotVersionError(2, 1), newer])
      expect(classifyError(err)).toEqual({
        kind: "unsupported-format",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState: null,
      });

    for (const err of [
      new StoreQuotaError(),
      new SpillQuotaError(),
      new DOMException("quota", "QuotaExceededError"),
    ]) {
      expect(classifyError(err), err.name).toEqual({
        kind: "quota",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState: null,
      });
    }

    for (const err of [new ClientClosedError(), new StoreClosedError()]) {
      expect(classifyError(err), err.name).toEqual({
        kind: "closed",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState: null,
      });
    }
  });

  it("never calls an import that was published safe to repeat, whatever ended it", () => {
    // Law: `mayHavePublished: false` means nothing took effect, and `retryable` that trying again
    // is safe (docs, engine, "Errors"). The imported database is stored here.
    const causes = [new StoreQuotaError(), new MemoryAdmissionError("reopen", 10, 0), "text"];
    for (const cause of causes)
      for (const why of ["cancelled", "memory", "failed", "cleanup"] as const) {
        const error = publishedUnopened(cause, why);
        for (const each of [error, wireRoundTrip(error)]) {
          expect(each).toBeInstanceOf(ImportPublishedError);
          expect(each.message).toMatch(/import was published, but .*open the database again/);
          expect(classifyError(each)).toEqual({
            kind: "unknown-outcome",
            retryable: false,
            mayHavePublished: true,
            connectionUsable: false,
            sqlState: "40003",
          });
          // Code that knows only the SQLSTATE (a client older than this error) does not repeat it.
          expect(classifyError({ sqlState: classifyError(each).sqlState })).toMatchObject({
            retryable: false,
            mayHavePublished: true,
          });
          // Also below an error that wraps it.
          expect(classifyError(new Error("import", { cause: each }))).toMatchObject({
            retryable: false,
            mayHavePublished: true,
          });
        }
      }
  });

  it("classifies cancelled, transient, ImportNotPublishedError, and RecordedFailureError", () => {
    expect(classifyError(new CancelledError())).toEqual({
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "57014",
    });
    expect(classifyError(new QueryCancelledError())).toEqual({
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "57014",
    });
    expect(classifyError(new DOMException("aborted", "AbortError"))).toEqual({
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
    expect(classifyError(new DOMException("timed out", "TimeoutError"))).toEqual({
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });

    // A minimum above the cap fails the same way on every retry; refused memory under pressure
    // (a reason given, or nothing measured) is retryable. `overCap` crosses the port.
    const overCap = new MemoryAdmissionError("op", 1024, 512);
    const pressure = new MemoryAdmissionError(
      "op",
      1024,
      512,
      "was refused memory for its read: retry once memory is free",
    );
    const unmeasured = new MemoryAdmissionError("live source", 1024, 0);
    expect([overCap.overCap, pressure.overCap, unmeasured.overCap]).toEqual([true, false, false]);
    for (const err of [overCap, wireRoundTrip(overCap)]) {
      expect(err).toBeInstanceOf(MemoryAdmissionError);
      expect(err).toMatchObject({ overCap: true, bytes: 1024, capacity: 512 });
      expect(classifyError(err)).toEqual({
        kind: "sql",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState: "53200",
      });
    }
    for (const err of [pressure, wireRoundTrip(pressure), unmeasured, wireRoundTrip(unmeasured)])
      expect(classifyError(err), err.message).toEqual({
        kind: "transient",
        retryable: true,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState: "53200",
      });
    // Memory refused below a statement, without a loan left to retry with, is the same error.
    for (const err of [
      new ReadDeniedError(1024),
      new PageBudgetError(1024),
      new ExpressionMemoryError(1024),
    ])
      expect(classifyError(err), err.message).toEqual(classifyError(pressure));
    // Its figures cross as fields; a plain-object cause never becomes Error("[object Object]").
    const wiredOverCap = wireRoundTrip(overCap);
    expect(overCap.cause).toEqual({ requestedBytes: 1024, admittedBytes: 512 });
    expect(wiredOverCap.cause).toBeUndefined();
    expect(JSON.stringify(toWireError(overCap))).not.toContain("[object Object]");
    expect(classifyError(new TransactionIdleTimeoutError(30_000))).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "25P03",
    });
    expect(classifyError(new SnapshotSourceChangedError())).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });

    expect(classifyError(new ImportNotPublishedError({ cause: new StoreQuotaError() }))).toEqual({
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "58030",
    });
    expect(
      classifyError(
        new ImportNotPublishedError({
          cause: new Error("io"),
          reopenError: new MemoryAdmissionError("reopen", 10, 0),
        }),
      ),
    ).toEqual({
      kind: "transient",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: "58030",
    });

    expect(classifyError(new RecordedFailureError("MINNOW_UNIQUE_VIOLATION"))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23505",
    });
    expect(classifyError(new RecordedFailureError("MINNOW_STORE_QUOTA"))).toEqual({
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
  });

  it("classifies the governor's four memory refusals: three deterministic, a knot transient, also over the wire", async () => {
    // Law (GOVERNOR-WAIT-POLICY point 5; memory-values.ts `overCap`): a refusal that fails the same
    // way on every retry, on an idle database too, is not retryable: a minimum above the cap, or
    // one that cannot fit beside what its own statement keeps or beside memory held for good. Only
    // a knot of several waiting statements unties once one of them finishes: retryable. Own
    // and lifetime refusals must not be retryable, or a client would retry a SQL INSERT of a
    // 64 MiB value forever.
    const MiB = 1 << 20;
    const refusalOf = async (work: Promise<unknown>): Promise<MemoryAdmissionError> => {
      const outcome = await work.then(
        () => null,
        (error: unknown) => error,
      );
      expect(outcome).toBeInstanceOf(MemoryAdmissionError);
      return outcome as MemoryAdmissionError;
    };
    const ask = (g: Governor, label: string, bytes: number, keep: readonly unknown[] = []) =>
      g.admitGroup({
        label,
        grants: [{ label, minimumBytes: bytes, spillable: false }],
        holdings: () => ({ grants: keep as never }),
        includesProgress: true,
      });

    // Above the cap.
    const over = await refusalOf(ask(new Governor(20 * MiB), "over", 21 * MiB));
    // Beside memory held for good.
    const held = new Governor(20 * MiB);
    const unregister = held.registerPermanent(() => 10 * MiB, "write path lifetime");
    const lifetime = await refusalOf(ask(held, "lifetime", 12 * MiB));
    unregister();
    // Beside what its own statement keeps (a knot of one).
    const owning = new Governor(32 * MiB);
    const keep = await owning.admit({ label: "keeps", minimumBytes: 20 * MiB, spillable: false });
    keep.allocate(20 * MiB);
    const own = await refusalOf(ask(owning, "own", 14 * MiB, [keep]));
    keep.close();
    // A knot of two waiting statements: the younger is refused for what the older keeps.
    const knotted = new Governor(20 * MiB);
    const k1 = await knotted.admit({ label: "S1 keeps", minimumBytes: 6 * MiB, spillable: false });
    const k2 = await knotted.admit({ label: "S2 keeps", minimumBytes: 4 * MiB, spillable: false });
    const finite = await knotted.admit({ label: "F", minimumBytes: 3 * MiB, spillable: false });
    let pinned = 0;
    const s1 = ask(knotted, "S1 asks", 8 * MiB, [k1]).then((grants) => {
      for (const grant of grants) grant.close();
    });
    const s2 = knotted.admitGroup({
      label: "S2 asks",
      grants: [{ label: "S2 asks", minimumBytes: 8 * MiB, spillable: false }],
      holdings: () => ({ grants: [k2], pinned: () => pinned }),
      includesProgress: true,
    });
    await new Promise((resolve) => setImmediate(resolve));
    pinned = 3 * MiB;
    finite.release(0);
    const knot = await refusalOf(s2);
    finite.close();
    k1.close();
    k2.close();
    await s1;

    expect([over, lifetime, own, knot].map((error) => [error.message, error.overCap])).toEqual([
      [
        `over needs a minimum above the cap: plan smaller batches (${String(21 * MiB)} bytes, ${String(20 * MiB)} available)`,
        true,
      ],
      [
        `lifetime needs memory held for good beside it (${String(12 * MiB)} bytes, ${String(10 * MiB)} available)`,
        true,
      ],
      [
        `own needs memory its own statement keeps beside it: plan smaller batches (${String(14 * MiB)} bytes, ${String(12 * MiB)} available)`,
        true,
      ],
      [
        expect.stringMatching(
          /^S2 asks needs memory other waiting statements keep: retry once they finish \(8388608 bytes, \d+ available\)$/,
        ),
        false,
      ],
    ]);
    const deterministic: ErrorClassification = {
      kind: "sql",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "53200",
    };
    for (const error of [over, lifetime, own])
      for (const each of [error, wireRoundTrip(error)]) {
        expect(each).toBeInstanceOf(MemoryAdmissionError);
        expect(each).toMatchObject({ overCap: true, bytes: error.bytes, capacity: error.capacity });
        expect(classifyError(each), each.message).toEqual(deterministic);
      }
    for (const each of [knot, wireRoundTrip(knot)]) {
      expect(each).toBeInstanceOf(MemoryAdmissionError);
      expect(each).toMatchObject({ overCap: false });
      expect(classifyError(each), each.message).toEqual({
        ...deterministic,
        kind: "transient",
        retryable: true,
      });
    }
  });

  it("classifies program limits, plan staleness, sequences and datetime syntax live and as recorded codes", () => {
    const sql = (sqlState: string): ErrorClassification => ({
      kind: "sql",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState,
    });
    const stale: ErrorClassification = {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "0A000",
    };
    const cases: ReadonlyArray<readonly [Error, string, ErrorClassification]> = [
      [new IndexKeyLimitError(3, 5_000, 2_712), "MINNOW_INDEX_KEY_TOO_LONG", sql("54000")],
      [new ValueTooLargeError(9_000, 4_096), "MINNOW_VALUE_TOO_LARGE", sql("54000")],
      [new SequenceExhaustedError(4), "MINNOW_SEQUENCE_EXHAUSTED", sql("2200H")],
      [new DatetimeSyntaxError("date", "2024-13-45x"), "MINNOW_DATETIME_SYNTAX", sql("22007")],
      [new PlanStaleError(1, 2), "MINNOW_PLAN_STALE", stale],
    ];
    for (const [error, code, expected] of cases) {
      expect((error as { code?: string }).code).toBe(code);
      // The live error, in process and across the port, and the ledger's recorded failure.
      const wired = fromWireError(structuredClone(toWireError(error)), defaultErrorRegistry);
      expect(classifyError(error), code).toEqual(expected);
      expect(classifyError(wired), `${code} wired`).toEqual(expected);
      expect(classifyError(new RecordedFailureError(code)), `${code} recorded`).toEqual(expected);
    }
    // A writer-only layout refusal is a statement error, never a newer stored format.
    const layout = new UnsupportedPageLayoutError("NUMERIC coefficients past 128 bits");
    expect(layout).toBeInstanceOf(MinnowError);
    expect(layout).not.toBeInstanceOf(DurableFormatError);
    expect(classifyError(layout)).toEqual(sql("0A000"));
    expect(classifyError(wireRoundTrip(layout))).toEqual(sql("0A000"));
    expect(
      classifyError({ name: "UnsupportedPageLayoutError", code: "MINNOW_PAGE_UNSUPPORTED_LAYOUT" })
        .kind,
    ).not.toBe("unsupported-format");
    // Plan staleness wins over a changed snapshot source when an error carries both identities, so
    // its SQLSTATE is not lost.
    for (const both of [
      { name: "SnapshotSourceChangedError", code: "MINNOW_PLAN_STALE" },
      { name: "PlanStaleError", code: "MINNOW_SNAPSHOT_SOURCE_CHANGED" },
    ])
      expect(classifyError(both)).toMatchObject({ kind: "transient", sqlState: "0A000" });
  });

  it("classifies SqlCompileError and OriginPersistenceRequiredError, live, wired and by name", async () => {
    const compile: ErrorClassification = {
      kind: "sql",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    };
    const parse = new SqlCompileError('syntax error at or near "SELEC"', 0, 5);
    expect(classifyError(parse)).toEqual(compile);
    expect(classifyError(wireRoundTrip(parse))).toEqual(compile);
    expect(classifyError({ name: "SqlCompileError", message: "x" })).toEqual(compile);
    expect(classifyError({ code: "MINNOW_SQL_COMPILE" })).toEqual(compile);
    expect(classifyError(new RecordedFailureError("MINNOW_SQL_COMPILE"))).toEqual(compile);
    expect(classifyError(new Error("wrapped", { cause: parse }))).toEqual(compile);

    const persistence: ErrorClassification = {
      kind: "quota",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    };
    const refused = new OriginPersistenceRequiredError("persistent storage was denied");
    expect(classifyError(refused)).toEqual(persistence);
    expect(classifyError(wireRoundTrip(refused))).toEqual(persistence);
    expect(classifyError({ name: "OriginPersistenceRequiredError" })).toEqual(persistence);
    expect(classifyError({ code: "MINNOW_ORIGIN_PERSISTENCE_REQUIRED" })).toEqual(persistence);

    // Both public entries export the classes `classifyError` and `instanceof` checks name.
    for (const entry of [await import("./entries/client.js"), await import("./entries/index.js")]) {
      expect(entry.OriginPersistenceRequiredError).toBe(OriginPersistenceRequiredError);
      expect(entry.UnsupportedCatalogError).toBe(UnsupportedCatalogError);
      expect(entry.UnsupportedEncodingError).toBe(UnsupportedEncodingError);
    }
  });

  it("looks recorded codes up as own entries and returns a fresh classification each time", () => {
    const unknown: ErrorClassification = {
      kind: "unknown",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    };
    // Inherited Object.prototype keys are not codes (a plain-object table answered
    // `[Function: Object]` for "constructor").
    for (const code of ["constructor", "__proto__", "toString", "hasOwnProperty", "valueOf"])
      expect(classifyError(new RecordedFailureError(code)), code).toEqual(unknown);
    const first = classifyError(new RecordedFailureError("MINNOW_UNIQUE_VIOLATION"));
    const second = classifyError(new RecordedFailureError("MINNOW_UNIQUE_VIOLATION"));
    expect(first).not.toBe(second);
    (first as { retryable: boolean }).retryable = true;
    (first as { kind: string }).kind = "transient";
    expect(classifyError(new RecordedFailureError("MINNOW_UNIQUE_VIOLATION"))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23505",
    });
  });

  it("bounds every recursive path: a cyclic or endless import cause chain never overflows", () => {
    const transient: ErrorClassification = {
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "58030",
    };
    // Two ImportNotPublishedErrors that are each other's cause: the import branch classifies its
    // cause, which classifies its cause, and so on (a stack overflow before the shared walk).
    const a = new ImportNotPublishedError();
    const b = new ImportNotPublishedError({ cause: a });
    Object.defineProperty(a, "cause", { value: b, configurable: true, writable: true });
    expect(classifyError(a)).toEqual(transient);
    expect(classifyError(b)).toEqual(transient);
    // The same cycle under a SQLSTATE wrapper (the unknown-outcome search) and a plain wrapper.
    expect(classifyError({ sqlState: "23505", cause: a })).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23505",
    });
    expect(classifyError(new Error("wrapper", { cause: a }))).toEqual(transient);
    // A self-cycle.
    const self = new ImportNotPublishedError();
    Object.defineProperty(self, "cause", { value: self, configurable: true, writable: true });
    expect(classifyError(self)).toEqual(transient);
    // A cycle ends at the record already being classified, not at the budget: the self-cycle's
    // cause is read once, never 64 times.
    let causeReads = 0;
    const counted = new Proxy(new ImportNotPublishedError(), {
      get(target, key, receiver) {
        if (key === "cause") {
          causeReads++;
          return counted;
        }
        return Reflect.get(target, key, receiver) as unknown;
      },
    });
    expect(classifyError(counted)).toEqual(transient);
    expect(causeReads).toBe(1);
    // A very long acyclic chain is bounded by the budget, not by the stack.
    let chain: Error = new StoreQuotaError();
    for (let i = 0; i < 100_000; i++) chain = new ImportNotPublishedError({ cause: chain });
    expect(() => classifyError(chain)).not.toThrow();
    expect(classifyError(chain).mayHavePublished).toBe(false);
  });

  it("classifies PostgreSQL SQLSTATE errors and unwraps cause chains safely", () => {
    expect(classifyError(new UniqueViolationError(1, 1, new Uint8Array()))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23505",
    });
    expect(
      classifyError(new ForeignKeyViolationError(1, 2, "missingParent", new Uint8Array())),
    ).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23503",
    });
    expect(classifyError(new RestrictViolationError(1, 2, new Uint8Array()))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23001",
    });
    expect(classifyError(new NotNullViolationError(1, 2, 0))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23502",
    });
    expect(classifyError(new CheckViolationError(1, 2, 0))).toEqual({
      kind: "constraint",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "23514",
    });

    expect(classifyError(new PlanningError("serialization", "40001"))).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "40001",
    });
    expect(classifyError({ name: "Error", sqlstate: "40p01" })).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "40P01",
    });
    expect(classifyError({ name: "Error", sqlState: "57014" })).toEqual({
      kind: "cancelled",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "57014",
    });
    expect(classifyError({ name: "Error", sqlState: "53300" })).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "53300",
    });
    expect(classifyError(new PlanningError("column does not exist", "42703"))).toEqual({
      kind: "sql",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "42703",
    });
    expect(classifyError(new DivisionByZeroError())).toEqual({
      kind: "sql",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "22012",
    });

    // Wrapper unwrapping.
    const wrapped = new Error("outer wrapper", {
      cause: new Error("mid", { cause: new OutcomeUnknownError("unresponsive") }),
    });
    expect(classifyError(wrapped)).toEqual({
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlState: null,
    });

    // Cyclic cause chain terminates cleanly as unknown.
    const cyclic: Error & { cause?: unknown } = new Error("cycle");
    cyclic.cause = cyclic;
    expect(classifyError(cyclic)).toEqual({
      kind: "unknown",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });

    // Non-Error and unrecognized values.
    for (const value of [null, undefined, "boom", 42, new Error("ordinary")]) {
      expect(classifyError(value)).toEqual({
        kind: "unknown",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: true,
        sqlState: null,
      });
    }

    // Wrapper carrying its own sqlState must not hide an unknown-outcome cause.
    expect(
      classifyError({
        sqlState: "23505",
        cause: new OutcomeUnknownError("unresponsive"),
      }),
    ).toEqual({
      kind: "unknown-outcome",
      retryable: false,
      mayHavePublished: true,
      connectionUsable: false,
      sqlState: null,
    });

    // Hostile Proxy throwing on property access never throws from classifyError().
    const hostile = new Proxy(
      {},
      {
        get() {
          throw new Error("trap");
        },
        getPrototypeOf() {
          throw new Error("proto trap");
        },
      },
    );
    expect(classifyError(hostile)).toEqual({
      kind: "unknown",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: null,
    });
  });

  it("classifies a sent in-flight write aborted by protocol.close() as mayHavePublished: true", async () => {
    const owner = await openOwner({ backend: new MemoryBackend() });
    const toOwner = new MessageChannel();
    const toClient = new MessageChannel();
    const protocol = new ProtocolClient();
    let dropReplies = false;
    let writeReplySeq: number | null = null;
    let resolveWriteReplied: (() => void) | null = null;
    const writeReplied = new Promise<void>((resolve) => {
      resolveWriteReplied = resolve;
    });

    try {
      // Relay between client and owner: lets handshake and DDL through, then drops owner replies.
      toClient.port2.onmessage = (event) => {
        toOwner.port1.postMessage(event.data);
      };
      toOwner.port1.onmessage = (event) => {
        if (!dropReplies) {
          toClient.port2.postMessage(event.data);
          return;
        }
        const message = event.data as { t?: unknown; seq?: unknown } | null;
        if (message?.t === "done" && message.seq === writeReplySeq) {
          resolveWriteReplied?.();
        }
      };

      owner.accept(toOwner.port2);
      await protocol.connect(toClient.port1);

      await protocol.send(
        {
          t: "statement",
          session: 0,
          text: "CREATE TABLE items (id INTEGER PRIMARY KEY)",
          prepared: null,
          knownColumnsVersion: -1,
          params: [],
          queryOnly: false,
          result: { windowBytes: 65_536, frameRows: null, wantRows: true, buffered: true },
        },
        { mutation: true },
      ).promise;

      dropReplies = true;

      const sentWrite = protocol.send(
        {
          t: "statement",
          session: 0,
          text: "INSERT INTO items VALUES (1)",
          prepared: null,
          knownColumnsVersion: -1,
          params: [],
          queryOnly: false,
          result: { windowBytes: 65_536, frameRows: null, wantRows: true, buffered: true },
        },
        { mutation: true },
      );
      writeReplySeq = sentWrite.seq;
      const sentRead = protocol.send({
        t: "statement",
        session: 0,
        text: "SELECT id FROM items",
        prepared: null,
        knownColumnsVersion: -1,
        params: [],
        queryOnly: true,
        result: { windowBytes: 65_536, frameRows: null, wantRows: true, buffered: true },
      });

      // Wait deterministically until the owner has committed the INSERT and posted its
      // (dropped) done reply before closing the client protocol.
      await writeReplied;
      protocol.close();

      let writeError: unknown;
      try {
        await sentWrite.promise;
      } catch (error) {
        writeError = error;
      }
      expect(writeError).toBeInstanceOf(OutcomeUnknownError);
      expect((writeError as OutcomeUnknownError).reason).toBe("closed");
      expect((writeError as OutcomeUnknownError).cause).toBeInstanceOf(ClientClosedError);
      expect(classifyError(writeError)).toEqual({
        kind: "unknown-outcome",
        retryable: false,
        mayHavePublished: true,
        connectionUsable: false,
        sqlState: null,
      });

      // In-flight read still rejects with ClientClosedError (mayHavePublished: false).
      let readError: unknown;
      try {
        await sentRead.promise;
      } catch (error) {
        readError = error;
      }
      expect(readError).toBeInstanceOf(ClientClosedError);
      expect(classifyError(readError)).toEqual({
        kind: "closed",
        retryable: false,
        mayHavePublished: false,
        connectionUsable: false,
        sqlState: null,
      });

      // Verify the write really did commit on the owner.
      const verifyChannel = new MessageChannel();
      const verifier = new ProtocolClient();
      try {
        owner.accept(verifyChannel.port2);
        await verifier.connect(verifyChannel.port1);
        const rows = await verifier.query("SELECT id FROM items");
        expect(decodeResult(rows).rows()).toEqual([{ id: 1 }]);
      } finally {
        verifier.close();
        verifyChannel.port1.close();
        verifyChannel.port2.close();
      }
    } finally {
      protocol.close();
      toOwner.port1.close();
      toOwner.port2.close();
      toClient.port1.close();
      toClient.port2.close();
      await owner.close();
    }
  });

  it("emits closed status from local MinnowDatabase.onStatusChange()", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const statuses: string[] = [];
    const unsubscribe = db.onStatusChange((status) => statuses.push(status));
    try {
      expect(db.status).toBe("ready");
      await db.close();
      expect(db.status).toBe("closed");
      expect(statuses).toEqual(["closed"]);
    } finally {
      unsubscribe();
    }
  });
});
