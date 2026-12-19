import { describe, expect, it } from "vitest";
import {
  CheckViolationError,
  ForeignKeyViolationError,
  NotNullViolationError,
  RestrictViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import { DivisionByZeroError, QueryCancelledError } from "../exec/errors.js";
import { PlanningError } from "../lower/errors.js";
import { UnsupportedCatalogError } from "../access/catalog-capabilities.js";
import { MemoryAdmissionError } from "../memory-values.js";
import {
  LegacySnapshotError,
  SnapshotFormatError,
  SnapshotSourceChangedError,
  SnapshotVersionError,
} from "../snapshot-errors.js";
import { OwnershipLostError, StoreClosedError } from "../storage/contract.js";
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
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  RecordedFailureError,
  RequestExpiredError,
  SessionLostError,
  SpaceFailedError,
  SpillQuotaError,
  StatementWithoutResultError,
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
import { ProtocolError } from "./protocol.js";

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
    expect(classifyError(new SupersededError(13))).toEqual({
      kind: "superseded",
      retryable: false,
      mayHavePublished: false,
      connectionUsable: false,
      sqlState: null,
    });

    // StoreLockedError matched by name or code (cross-realm / Lane 2 compatible).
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
    expect(wiredCatalog).toBeInstanceOf(DurableFormatError);
    expect(wiredCatalog).toMatchObject({
      name: "UnsupportedCatalogError",
      code: "MINNOW_CATALOG_UNSUPPORTED",
      feature: "v2-feature",
    });
    for (const err of [
      new DurableFormatError("unsupported version"),
      new UnsupportedCatalogError("v2-feature"),
      wiredCatalog,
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

    expect(classifyError(new MemoryAdmissionError("op", 1024, 512))).toEqual({
      kind: "transient",
      retryable: true,
      mayHavePublished: false,
      connectionUsable: true,
      sqlState: "53200",
    });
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
