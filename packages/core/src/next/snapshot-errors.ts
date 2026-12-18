/** Page-safe snapshot errors. Native codecs re-export these exact classes. */
import { MinnowError } from "../minnow-error.js";

export class SnapshotFormatError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_FORMAT";
  constructor(message: string) {
    super(message);
    this.name = "SnapshotFormatError";
  }
}

export class SnapshotBudgetError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_BUDGET";
  constructor(readonly bytes: number) {
    super(`Snapshot needs ${String(bytes)} charged bytes`);
    this.name = "SnapshotBudgetError";
  }
}

export class LegacySnapshotError extends MinnowError {
  readonly code = "MINNOW_LEGACY_DATA";
  constructor() {
    super(
      "This snapshot was written by Minnow 0.x; Minnow 1.0 does not load it. The archive and target are unchanged. Use Minnow 0.x to read it or start fresh.",
    );
    this.name = "LegacySnapshotError";
  }
}

/**
 * The snapshot's header is intact (its checksum holds) but names a snapshot version or codec set
 * this build does not read: a newer Minnow wrote it. Not damage; the archive and the target are
 * unchanged. Load it with a Minnow that reads `version` and `codecSet`.
 */
export class SnapshotVersionError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_VERSION";
  constructor(
    readonly version: number,
    readonly codecSet: number,
  ) {
    super(
      `This snapshot was written by a newer Minnow (snapshot version ${String(version)}, codec set ${String(codecSet)}) than this build reads. The archive and target are unchanged. Load it with a newer Minnow.`,
    );
    this.name = "SnapshotVersionError";
  }
}

export class SnapshotScopeError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_SCOPE";
  constructor(message: string) {
    super(message);
    this.name = "SnapshotScopeError";
  }
}

export class SnapshotSourceChangedError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_SOURCE_CHANGED";
  constructor() {
    super("Snapshot source changed during load; retry with an immutable source");
    this.name = "SnapshotSourceChangedError";
  }
}

export class SnapshotHandleError extends MinnowError {
  readonly code = "MINNOW_SNAPSHOT_HANDLE";
  constructor(message: string) {
    super(message);
    this.name = "SnapshotHandleError";
  }
}
