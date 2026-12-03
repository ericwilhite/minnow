/**
 * The crash sweep's verifier (crash-sweep.test-support.ts `verify`) is itself an oracle: it must
 * refuse a recovered store that no crash of the history could leave. One transaction that replaces
 * rows [1, 2] with [3, 4] (insert-truncate-insert) has exactly two legal recoveries; a store holding
 * all four keys or none of them is neither (#88 review: two independent all-or-none groups accepted
 * both).
 *
 * Law: PostgreSQL commits a transaction atomically (all of its effects or none).
 */
import { expect, it } from "vitest";
import { verify, type Outcome } from "./crash-sweep.test-support.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

for (const image of ["both generations", "neither generation", "the old rows", "the new rows"])
  it(`the sweep verifier judges a recovery holding ${image} of one replacing commit`, async () => {
    const h = new Harness();
    const path = await h.open();
    let t = 0;
    await autocommit(path, async (st) => {
      t =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
    });
    const images: Record<string, number[]> = {
      "both generations": [1, 2, 3, 4],
      "neither generation": [],
      "the old rows": [1, 2],
      "the new rows": [3, 4],
    };
    const keys = images[image] ?? [];
    if (keys.length > 0)
      await autocommit(path, (st) =>
        st.table(t).insert(batch(ints(keys), ints(keys.map((k) => k * 10))), null),
      );
    await h.close();
    const before = [1, 2];
    const after = [3, 4];
    const outcome: Outcome = {
      acked: new Map(before.map((k) => [k, k * 10])),
      uncertain: new Map<number, Array<number | "deleted" | "absent">>([
        ...before.map((k): [number, Array<number | "deleted">] => [k, [k * 10, "deleted"]]),
        ...after.map((k): [number, Array<number | "absent">] => [k, ["absent", k * 10]]),
      ]),
      atomic: [],
      replacements: [{ before, after }],
    };
    const legal = image === "the old rows" || image === "the new rows";
    if (legal) await verify(h, outcome);
    else await expect(verify(h, outcome)).rejects.toThrow(/before or after/);
  });
