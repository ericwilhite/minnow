/**
 * Errors that cross module boundaries, defined once so every side (storage acquisition,
 * the owner, the client) throws and recognizes the same class and `code`.
 */
import { markMinnowError, MinnowError } from "../minnow-error.js";

/**
 * An error made on first use and shared from then on: a sentinel compared by identity, or a
 * shared abort reason. Use it instead of an error in a module constant. A browser worker resolves
 * an error's source positions when it is made, and for a frame of the module's own body V8 parses
 * the whole script again: about 60 ms of every page load for the bundled engine
 * (owner/module-evaluation.test.ts).
 */
export function sharedError<T extends Error>(make: () => T): () => T {
  let made: T | undefined;
  return () => {
    if (made === undefined) {
      made = make();
      // Do not retain the first caller's stack for the worker's lifetime.
      Reflect.set(made, "stack", "");
    }
    return made;
  };
}

/** Raised when a persisted durable format header or feature flag is unsupported. */
export class DurableFormatError extends MinnowError {
  readonly code: string = "MINNOW_FORMAT_UNSUPPORTED";
  /**
   * Which build wrote what this one cannot read. A build opens every format released before it, so
   * it is a newer one, except for a development format (`"older"`), which only that build opens.
   */
  readonly writtenBy: "older" | "newer";
  constructor(message: string, writtenBy: "older" | "newer" = "newer") {
    super(message);
    this.name = "DurableFormatError";
    this.writtenBy = writtenBy;
  }
}

/**
 * A durable record names an encoding version this build does not read (format/encoding.ts
 * `requireEncoding`): data from a newer build, never corruption. A `DurableFormatError`, so it is
 * classified `unsupported-format` and crosses the worker port as itself.
 */
export class UnsupportedEncodingError extends DurableFormatError {
  override readonly code: string = "MINNOW_UNSUPPORTED_ENCODING";
  constructor(
    readonly format: string,
    readonly version: number,
    readonly supported: readonly number[],
  ) {
    super(`Unknown ${format} encoding ${String(version)}; expected ${supported.join(", ")}`);
    this.name = "UnsupportedEncodingError";
  }
}

/**
 * The catalog requires a feature this build does not understand (access/catalog-capabilities.ts):
 * a newer build wrote it. A `DurableFormatError`, classified `unsupported-format`.
 */
export class UnsupportedCatalogError extends DurableFormatError {
  override readonly code: string = "MINNOW_CATALOG_UNSUPPORTED";
  constructor(readonly feature: string) {
    super(`Unsupported required catalog feature: ${feature}`);
    this.name = "UnsupportedCatalogError";
  }
}

/**
 * The database owner did not respond in time: a frozen or hung owner still holds the storage
 * fence (storage/fence.ts acquisition), or did not answer a client (owner/client protocol). The
 * caller reports it and may retry later.
 */
export class OwnerUnresponsiveError extends MinnowError {
  readonly code = "MINNOW_OWNER_UNRESPONSIVE";
  constructor(timeoutMs: number) {
    super(`The database owner did not respond within ${String(timeoutMs)} ms`);
    this.name = "OwnerUnresponsiveError";
  }
}

/**
 * A request arrived later than the retry window allows (format/ledger.ts `expired`). It was not
 * executed; its original attempt may or may not have committed, and that can no longer be known.
 */
export class RequestExpiredError extends MinnowError {
  readonly code = "MINNOW_REQUEST_EXPIRED";
  constructor(sequence: number, ageMs: number) {
    super(
      `Request ${String(sequence)} expired: sent ${String(ageMs)} ms ago, past the retry window`,
    );
    this.name = "RequestExpiredError";
  }
}

/**
 * Connection state a request depended on is gone. Whether anything of the request took effect is
 * its `effect` (below): `none` only when that is proven, `unknown` otherwise. What was lost:
 * - `transaction`: a statement of an explicit transaction arrived after its session's generation
 *   ended (a reconnect, format/ledger.ts `sessionLost`), or the owner changed under it. The
 *   session refuses work until the client sends ROLLBACK and the owner confirms it.
 * - `cursor`, `subscription`, `result`: the owner changed or dropped the client's pins (liveness
 *   lock released, a page restored from bfcache, an abandoned stream). Open it again.
 * One class across all layers: the owner re-exports it and rehydrates it on the wire.
 */
export class SessionLostError extends MinnowError {
  readonly code = "MINNOW_SESSION_LOST";
  readonly lost: "transaction" | "cursor" | "subscription" | "result";
  /** The request's sequence, when one request was refused. */
  readonly sequence: number | null;
  /**
   * What is known about the request's effect. `none`: proven to have changed nothing (it was
   * never sent, it ran only inside a transaction that rolled back, or the ledger has no commit
   * for it). `unknown`: it may have taken effect (a multi-statement text, a result whose statement
   * had passed its commit point): check before retrying.
   */
  readonly effect: "none" | "unknown";
  constructor(
    lost: "transaction" | "cursor" | "subscription" | "result",
    sequence?: number,
    effect: "none" | "unknown" = "none",
  ) {
    const outcome =
      (effect === "none"
        ? "nothing took effect"
        : "it may have taken effect before the connection changed: check before retrying") +
      (lost === "transaction" ? "; send ROLLBACK to use the session again" : "");
    super(
      sequence === undefined
        ? `The ${lost} was lost when the connection to the database owner changed; ${outcome}`
        : `Request ${String(sequence)} belongs to a ${lost} that was lost when the connection to the database owner changed; ${outcome}`,
    );
    this.name = "SessionLostError";
    this.lost = lost;
    this.sequence = sequence ?? null;
    this.effect = effect;
  }
}

/**
 * Raised when a SQL statement uses a construct Minnow does not support (SQLSTATE 0A000,
 * feature_not_supported).
 * - `stage: "lower"`: lowering refused the statement.
 * - `stage: "execute"`: the executor lacks an operator, overload, or type.
 */
export class UnsupportedPlanError extends MinnowError {
  readonly code = "MINNOW_UNSUPPORTED_PLAN";
  override readonly sqlState = "0A000";
  readonly stage: "lower" | "execute";
  /** A stable key for what is missing (lowering's construct keys; null when not classified). */
  readonly construct: string | null;
  constructor(
    what: string,
    options: { readonly stage?: "lower" | "execute"; readonly construct?: string } = {},
  ) {
    const stage = options.stage ?? "execute";
    super(
      stage === "execute"
        ? `The executor does not support ${what}`
        : `Not supported yet (${options.construct ?? "unclassified"}): ${what}`,
    );
    this.name = "UnsupportedPlanError";
    this.stage = stage;
    this.construct = options.construct ?? null;
  }
}

/** A valid durable identity has no successor; replacement must not wrap it. */
export class DatabaseIdentityExhaustedError extends MinnowError {
  readonly code = "MINNOW_DATABASE_ID_EXHAUSTED";
  constructor() {
    super("Database restore identity is exhausted; create a fresh database");
    this.name = "DatabaseIdentityExhaustedError";
  }
}

/** A restore replaces the database, so the old session's outcomes no longer describe it. */
export class DatabaseReplacedError extends MinnowError {
  readonly code = "MINNOW_DATABASE_REPLACED";
  constructor() {
    super("The database was replaced from a snapshot. Close this client and open a new client.");
    this.name = "DatabaseReplacedError";
  }
}

/** An indexed key value exceeds the index key length limit (PostgreSQL 54000, program_limit_exceeded). */
export class IndexKeyLimitError extends RangeError {
  readonly code = "MINNOW_INDEX_KEY_TOO_LONG";
  readonly sqlState = "54000";
  static {
    markMinnowError(this);
  }
  constructor(
    readonly indexId: number,
    readonly units: number,
    readonly maximum: number,
  ) {
    super(
      `Index ${String(indexId)} key needs ${String(units)} units; this path permits ${String(maximum)}`,
    );
    this.name = "IndexKeyLimitError";
  }
}

/**
 * The browser declined or could not provide eviction protection required by the application.
 *
 * This is separate from adapter durability. Strict IndexedDB/OPFS commits protect against torn
 * or reordered writes; only the browser can protect an entire origin from quota eviction.
 */
export class OriginPersistenceRequiredError extends MinnowError {
  readonly code = "MINNOW_ORIGIN_PERSISTENCE_REQUIRED";
  override readonly name = "OriginPersistenceRequiredError";
}

/** Manifest metadata (root, group directory, group root) that cannot be what was written. */
export class ManifestCorruptionError extends MinnowError {
  readonly code: string = "MINNOW_MANIFEST_CORRUPT";
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "ManifestCorruptionError";
  }
}

/** The write-ahead log lost or changed something it had acknowledged. */
export class LogCorruptionError extends MinnowError {
  readonly code = "MINNOW_LOG_CORRUPT";
  constructor(message: string) {
    super(message);
    this.name = "LogCorruptionError";
  }
}
