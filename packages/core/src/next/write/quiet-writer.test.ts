/**
 * A writer that committed a few MiB and then goes quiet or closes. The log makes those rows
 * durable, so nothing is owed: a store that is slow or full just then must not cost the app its
 * close or its database.
 */
import { expect, it } from "vitest";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

/** The owner's step-down drain (owner/election.ts `STEP_DOWN_DRAIN_MS`); write/ may not import it. */
const STEP_DOWN_DRAIN_MS = 500;
const ROWS = 3_000;
/** Rows a new snapshot sees. */
async function rowCount(path: WritePathImpl, table: number): Promise<number> {
  const view = path.pin();
  try {
    return (await rowsOf(view, table)).length;
  } finally {
    view.release();
  }
}
const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

async function written(beforeFlushPublish: () => Promise<void>) {
  const harness = new Harness("strict", "memory", undefined, undefined, { beforeFlushPublish });
  const path = await harness.open();
  let table = 0;
  await autocommit(path, async (s) => {
    const input = tableInput("t", [column("id", INT, false), column("v", TEXT)]);
    table = (await s.changeCatalog({ kind: "createTable", table: input })).id ?? 0;
  });
  const insert = (first: number, count: number) =>
    autocommit(path, (s) =>
      s
        .table(table)
        .insert(
          batch(
            ints(Array.from({ length: count }, (_, row) => first + row)),
            texts(Array.from({ length: count }, () => "x".repeat(1_000))),
          ),
          null,
        ),
    );
  await insert(0, ROWS);
  return { harness, path, table, insert };
}

for (const [when, waitMs] of [
  ["at once", 0],
  ["after a pause", 2_200],
] as const)
  it(`closes within the owner's drain on a slow store, ${when}`, async () => {
    const { harness, table } = await written(() => pause(1_500));
    await pause(waitMs);
    const started = performance.now();
    await harness.close();
    expect(performance.now() - started).toBeLessThan(STEP_DOWN_DRAIN_MS);
    const reopened = await harness.open();
    expect(await rowCount(reopened, table)).toBe(ROWS);
    await harness.close();
  });

it("keeps serving when the store is full while the app is idle", async () => {
  const { harness, path, table, insert } = await written(() =>
    Promise.reject(new DOMException("The quota has been exceeded.", "QuotaExceededError")),
  );
  await pause(3_000);
  expect(path.failure).toBeNull();
  await insert(ROWS, 1);
  expect(await rowCount(path, table)).toBe(ROWS + 1);
  await harness.close();
});
