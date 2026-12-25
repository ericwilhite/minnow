/**
 * The write statements that were reported to wait forever at small caps, or to run their trigger
 * bodies row by row (harness and law: write-form-pressure.test.fixture.ts).
 */
import { expect, it, vi } from "vitest";
import { triggerBatchWork } from "../owner/trigger-batches.js";
import { database, type FormName } from "./write-form-pressure.test.fixture.js";

vi.setConfig({ testTimeout: 600_000 });

/** Statements that waited forever at 32 MB, or ran their trigger bodies row by row, and their rows. */
const REPORTED = [
  ["update from group by", 60_000],
  ["update trigger", 60_000],
  ["insert trigger", 60_000],
  ["delete trigger", 50_000],
  ["delete cascade", 60_000],
] as const satisfies ReadonlyArray<readonly [FormName, number]>;

it("finishes the reported statements at 32 MB, their trigger bodies in batches", async () => {
  const opened = await database(32);
  try {
    for (const [name, rows] of REPORTED) {
      Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
      expect(await opened.run(name, { rows, wide: false, cursor: false }), name).toBeNull();
      if (name.endsWith(" trigger")) expect(triggerBatchWork.statements, name).toBeGreaterThan(0);
      expect(triggerBatchWork.fallbacks, name).toBe(0);
    }
  } finally {
    await opened.close();
  }
});

// A trigger body's row step waited for a merge to let go of its snapshot, and the merge for memory
// the statement kept.
it("refuses a large trigger statement beside a merge", async () => {
  const opened = await database(22);
  try {
    const shape = { rows: 60_000, wide: false, cursor: false };
    expect(await opened.run("update trigger", shape)).toMatchObject({ sqlState: "53200" });
  } finally {
    await opened.close();
  }
});
