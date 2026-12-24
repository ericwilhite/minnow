/**
 * The rows several operators read (shared-rows.ts): what they may hold, and when they go. What a
 * reader gets is compared with PostgreSQL in testing/shared-rows-pglite.test.ts.
 */
import { afterEach, describe, expect, it } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import type { Batch } from "../vector/vector.js";
import { ANYNUM, INT, TEXT, valueAt, vectorOf, type Value } from "./join-fixtures.js";
import type { Operator } from "./pipeline.js";
import { rowsBudget, RowsRefused, SharedRows, type RowsBudget } from "./shared-rows.js";

const CAP = 8 * 1024 * 1024;
let governor = new Governor(CAP);
afterEach(() => {
  expect(governor.usedBytes).toBe(0);
  governor = new Governor(CAP);
});
const grantOf = (label = "rows"): Grant => {
  const grant = governor.tryAdmit({ label, minimumBytes: 0, spillable: true });
  if (grant === null) throw new Error("Expected a grant");
  return grant;
};
const batchOf = (from: number, n: number): Batch => ({
  length: n,
  selection: null,
  columns: [
    vectorOf(
      INT,
      Array.from({ length: n }, (_, k) => from + k),
    ),
    vectorOf(
      TEXT,
      Array.from({ length: n }, (_, k) => (k % 5 === 0 ? null : `é${String(from + k)}`)),
    ),
  ],
});
/** Reads until `gate` says stop, and waits for it between two batches. */
function reader(ready: () => Promise<void> = () => Promise.resolve()) {
  const rows: Value[][] = [];
  const sink: Operator = {
    push(batch) {
      for (let k = 0; k < batch.length; k++)
        rows.push(batch.columns.map((column) => valueAt(column, k)));
      return "blocked";
    },
    ready,
    finish: () => undefined,
    abort: () => undefined,
  };
  return { rows, sink };
}
const read = (rows: SharedRows, sink: Operator, columns = [0, 1], stopped = () => false) =>
  Promise.resolve(rows.read(columns, sink, stopped, new AbortController().signal));

describe("rows that several operators read", () => {
  it("are read whole and in order by each, in the columns it wants", async () => {
    const rows = new SharedRows([INT, TEXT], grantOf(), rowsBudget(CAP));
    for (let from = 0; from < 9000; from += 1500) rows.append(batchOf(from, 1500));
    rows.append({ ...batchOf(9000, 10), selection: { rows: Uint16Array.of(2, 4), count: 2 } });
    rows.complete();
    const a = reader(),
      b = reader();
    // One starts while the other is between two batches.
    await Promise.all([read(rows, a.sink), read(rows, b.sink, [1])]);
    expect(a.rows).toHaveLength(9002);
    expect(a.rows.map(([id]) => id)).toEqual([
      ...Array.from({ length: 9000 }, (_, k) => k),
      9002,
      9004,
    ]);
    expect(b.rows).toEqual(a.rows.map(([, text]) => [text]));
    const c = reader();
    await read(rows, c.sink, [0], () => c.rows.length > 0);
    expect(c.rows.length).toBeLessThan(9000);
    expect(rows.kept).toBe(true);
    rows.close();
  });

  it("stop at the budget all the rows of a statement have, and give it back", () => {
    const budget: RowsBudget = { bytes: 100_000 };
    const first = new SharedRows([INT, TEXT], grantOf(), budget);
    first.append(batchOf(0, 1000));
    expect(budget.bytes).toBeLessThan(90_000);
    const second = new SharedRows([INT, TEXT], grantOf(), budget);
    expect(() => {
      for (let from = 0; from < 100_000; from += 1000) second.append(batchOf(from, 1000));
    }).toThrow(RowsRefused);
    second.close();
    first.close();
    expect(budget.bytes).toBe(100_000);
  });

  it("count every number past 38 digits", () => {
    const n = 50;
    const wide: Batch = {
      length: n,
      selection: null,
      columns: [
        {
          form: "flat",
          type: ANYNUM,
          length: n,
          validity: null,
          data: {
            layout: "decimal",
            scale: 0,
            scales: null,
            coefficients: {
              repr: "wide",
              values: Array.from({ length: n }, (_, k) => 10n ** BigInt(3000 + k)),
            },
            specials: null,
          },
        },
      ],
    };
    // A store counts those it has when it turns to such numbers, refused or not.
    const small: Batch = {
      length: n,
      selection: null,
      columns: [
        vectorOf(
          ANYNUM,
          Array.from({ length: n }, (_, k) => k),
        ),
      ],
    };
    const budget: RowsBudget = { bytes: 300_000 };
    for (const first of [small, wide]) {
      const rows = new SharedRows([ANYNUM], grantOf(), budget);
      rows.append(first);
      rows.append(wide);
      const each = 1200 * n;
      expect(300_000 - budget.bytes).toBeGreaterThan(first === wide ? 2 * each : each);
      expect(() => {
        for (let k = 0; k < 10; k++) rows.append(wide);
      }).toThrow(RowsRefused);
      rows.close();
      expect(budget.bytes).toBe(300_000);
      expect(governor.usedBytes).toBe(0);
    }
  });

  it("go when memory is needed, but not under a reader", async () => {
    const rows = new SharedRows([INT, TEXT], grantOf(), rowsBudget(CAP));
    for (let from = 0; from < 9000; from += 1500) rows.append(batchOf(from, 1500));
    // The plan that fills them asks for memory itself.
    const other = grantOf("other");
    await other.reclaimRoom?.(CAP);
    expect(rows.kept).toBe(true);
    rows.complete();

    let resume = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const a = reader(() => gate),
      reading = read(rows, a.sink);
    await other.reclaimRoom?.(CAP);
    expect(rows.kept).toBe(true);
    resume();
    await reading;
    expect(a.rows).toHaveLength(9000);
    expect(rows.kept).toBe(true);

    await other.reclaimRoom?.(CAP);
    expect(rows.kept).toBe(false);
    expect(() => rows.read([0], a.sink, () => false, new AbortController().signal)).toThrow(
      "given back",
    );
    other.close();
  });

  it("fail a reader whose rows are gone, and never end it early", async () => {
    const rows = new SharedRows([INT, TEXT], grantOf(), rowsBudget(CAP));
    for (let from = 0; from < 9000; from += 1500) rows.append(batchOf(from, 1500));
    rows.complete();
    let resume = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    let enough = false;
    const a = reader(() => gate),
      reading = read(rows, a.sink),
      stopping = read(rows, reader(() => gate).sink, [0], () => enough);
    // Nothing in the engine does this.
    rows.close();
    // That the rows are gone is nothing to a reader that wants no more.
    enough = true;
    resume();
    await expect(reading).rejects.toThrow("given back while they were read");
    expect(a.rows.length).toBeLessThan(9000);
    await stopping;
  });

  it("go after their last reader when someone waits for memory", async () => {
    const holder = governor.tryAdmit({
      label: "holder",
      minimumBytes: 6_500_000,
      spillable: false,
    });
    const rows = new SharedRows([INT, TEXT], grantOf(), rowsBudget(CAP));
    for (let from = 0; from < 9000; from += 1500) rows.append(batchOf(from, 1500));
    rows.complete();
    let resume = (): void => undefined;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    const a = reader(() => gate),
      reading = read(rows, a.sink);
    let admitted = false;
    const waiting = governor
      .admit({ label: "waiting", minimumBytes: 700_000, spillable: false })
      .then((grant) => {
        admitted = true;
        grant.close();
      });
    await new Promise((resolve) => setTimeout(resolve, 5));
    expect(admitted).toBe(false);
    resume();
    await reading;
    expect(rows.kept).toBe(false);
    await waiting;
    holder?.close();
  });
});
