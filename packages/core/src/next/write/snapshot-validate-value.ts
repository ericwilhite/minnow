/** Portable load shares the native export grammar. Storage leases remain charged through
 * parser close; quota/replay/cancellation errors keep the loader's original retry policy. */
import { SnapshotFormatError } from "../format/snapshot.js";
import type { ExtentReader } from "../storage/extents.js";
import {
  SnapshotAccount,
  SnapshotColumnBytes,
  snapshotCheck,
  snapshotPace,
  type SnapshotStagedColumn,
} from "./snapshot-stage.js";
import { StructuredValueCorruptionError, validateStructuredParts } from "./structured-value.js";

export async function validateSnapshotValue(
  column: SnapshotStagedColumn,
  space: ExtentReader,
  offset: number,
  length: number,
): Promise<void> {
  const type = column.column.type;
  const allowedValues = column.column.allowedValues;
  if (allowedValues !== undefined)
    snapshotCheck(type.kind === "text", "Closed text set requires text column");
  if (type.kind === "bytes") return;
  snapshotCheck(
    ["array", "json", "enum", "text"].includes(type.kind),
    "Unsupported structured portable type",
  );
  const account = new SnapshotAccount(column.budget);
  try {
    let candidates: Uint8Array | null = null;
    let decoder: TextDecoder | null = null;
    let position = 0;
    if (allowedValues !== undefined) {
      account.take(allowedValues.length + 128);
      candidates = new Uint8Array(allowedValues.length).fill(1);
      decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
    }
    const consumeText = (decoded: string) => {
      if (allowedValues === undefined || candidates === null) return;
      for (let i = 0; i < allowedValues.length; i++)
        if (candidates[i] === 1 && !allowedValues[i]?.startsWith(decoded, position))
          candidates[i] = 0;
      position += decoded.length;
    };
    // The helper prepays its original131072-byte parser workspace BEFORE entering
    // this producer. Its iterator close runs this finally BEFORE parser credit returns.
    const parts = async function* () {
      const source = new SnapshotColumnBytes(column, space);
      try {
        yield* source.parts(offset, length);
      } finally {
        source.close();
      }
    };
    await validateStructuredParts(
      type,
      parts,
      length,
      {
        take: (bytes) => account.take(bytes),
        free: (bytes) => account.free(bytes),
        pace: () => snapshotPace(column.work) ?? Promise.resolve(),
      },
      (part) => {
        if (decoder !== null) consumeText(decoder.decode(part, { stream: true }));
      },
    );
    if (allowedValues !== undefined && candidates !== null && decoder !== null) {
      consumeText(decoder.decode());
      snapshotCheck(
        allowedValues.some((label, i) => candidates[i] === 1 && label.length === position),
        "Portable value is outside column allowedValues",
      );
    }
  } catch (error) {
    if (error instanceof StructuredValueCorruptionError)
      throw new SnapshotFormatError(error.message);
    throw error;
  } finally {
    account.close();
  }
}
