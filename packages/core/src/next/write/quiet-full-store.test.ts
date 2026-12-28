/**
 * A store that fills up at any store call while the app is idle. Every committed row is durable in
 * the log, so optional background work that meets the full store may not end the write path.
 */
import { expect, it } from "vitest";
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

const ROWS = 3_000;
/** More store writes than one flush of these rows makes. */
const CALLS = 24;

type Refusing = "every write" | "the publication";

async function idleOnStoreFullAfter(
  calls: number,
  refusing: Refusing,
  store: "memory" | "sim",
): Promise<string | null> {
  const harness = new Harness("strict", store);
  let left = Infinity;
  const open = harness.backend.open.bind(harness.backend);
  harness.backend.open = async (lease) => {
    const session = await open(lease);
    const write = session.writeData.bind(session);
    const publish = session.publish.bind(session);
    session.publish = async (root) => {
      if (left-- <= 0) throw new DOMException("The quota has been exceeded.", "QuotaExceededError");
      return publish(root);
    };
    if (refusing === "every write")
      session.writeData = async (offset, bytes, options) => {
        if (left-- <= 0)
          throw new DOMException("The quota has been exceeded.", "QuotaExceededError");
        return write(offset, bytes, options);
      };
    return session;
  };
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
  left = calls;
  await new Promise((resolve) => setTimeout(resolve, 3_000));
  if (path.failure !== null) return `failed: ${String(path.failure)}`;
  await insert(ROWS, 1);
  const view = path.pin();
  const rows = (await rowsOf(view, table)).length;
  view.release();
  left = Infinity;
  await harness.close();
  return rows === ROWS + 1 ? null : `${String(rows)} rows`;
}

for (const store of ["memory", "sim"] as const) {
  it(`keeps serving when the store fills up at any write while the app is idle (${store})`, async () => {
    const points = Array.from({ length: CALLS }, (_, calls) => calls);
    const outcomes = await Promise.all(
      points.map((calls) => idleOnStoreFullAfter(calls, "every write", store)),
    );
    expect(
      outcomes.flatMap((bad, calls) => (bad === null ? [] : [`after ${String(calls)}: ${bad}`])),
    ).toEqual([]);
  }, 60_000);

  it(`keeps serving when only the publication finds the store full while idle (${store})`, async () => {
    expect(await idleOnStoreFullAfter(0, "the publication", store)).toBeNull();
  }, 60_000);
}
