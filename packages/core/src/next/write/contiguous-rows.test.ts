import { expect, it } from "vitest";
import { readIndexedRows } from "./rows.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

it("reads a contiguous run with the values and allocation order of scattered rows", async () => {
  const harness = new Harness("strict", "sim");
  const path = await harness.open();
  let id = 0;
  await autocommit(path, async (s) => {
    const table = tableInput(
      "t",
      [column("a", INT, false), column("b", INT, false), column("c", INT), column("d", TEXT)],
      { primaryKey: null },
    );
    id = (await s.changeCatalog({ kind: "createTable", table })).id ?? 0;
  });
  // Both selections below spell 1, 2, 3, 4. The second jumps backwards and cannot
  // use a range copy. A NULL and two arena growths exercise the row-wise fallback.
  const a = [0, 1, 2, 3, 4, 3, 1, 4, 2];
  await autocommit(path, (s) =>
    s
      .table(id)
      .insert(
        batch(
          ints(a),
          ints(a.map((v) => -v)),
          ints(a.map((v) => (v === 2 ? null : v))),
          texts(a.map((v) => "x".repeat(v * 256))),
        ),
        null,
      ),
  );
  const view = path.pin();
  try {
    const trace: number[] = [];
    const budget = {
      allocate(bytes: number) {
        trace.push(bytes);
        return true;
      },
      free(bytes: number) {
        trace.push(-bytes);
      },
    };
    const table = view.table(id, { budget });
    expect(table.segments[0]?.kind).toBe("memory");
    for (const count of [2, 4]) {
      const wanted = new Set(table.columns.slice(0, count).map((c) => c.id));
      const read = async (positions: number[]) => {
        trace.length = 0;
        const ids = positions.map((p) => table.rowId(p));
        const { vectors, charged } = await readIndexedRows(table, ids, budget, wanted);
        budget.free(charged);
        expect(trace.reduce((sum, n) => sum + n, 0)).toBe(0);
        return { trace: [...trace], vectors, charged };
      };
      expect(await read([1, 2, 3, 4])).toEqual(await read([6, 8, 5, 7]));
    }
  } finally {
    view.release();
    await harness.close();
  }
});
