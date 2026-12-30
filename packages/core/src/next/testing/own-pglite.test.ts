/** `ownPglite`: a test that ran into its time limit leaves nothing for the next one. */
import { expect, it as test } from "vitest";
import { ownPglite } from "./own-pglite.test-support.js";

let prepared = 0;
const { pg, it } = ownPglite(async (fresh) => {
  prepared++;
  await fresh.exec("CREATE TABLE t(id int); INSERT INTO t VALUES (1)");
});
/** Module state, as a suite's switches are: a body restores it in its `finally`. */
let threshold = 0;
let stopped = "";
let left: PromiseLike<unknown> | undefined;

const rows = async () => (await pg.query("SELECT id FROM t ORDER BY id")).rows;

it("gives a test the prepared database", async () => {
  expect(await rows()).toEqual([{ id: 1 }]);
});

// It passes by failing: its body goes on well after its limit.
it.fails(
  "ends a test at its limit",
  async () => {
    threshold = 7;
    left = pg.query("SELECT 1");
    try {
      for (;;) {
        await pg.exec("DELETE FROM t; INSERT INTO t VALUES (99)");
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    } catch (error) {
      stopped = String(error);
      throw error;
    } finally {
      threshold = 0;
    }
  },
  100,
);

it("starts the next test after that body has stopped, over a new database", async () => {
  expect(stopped).toMatch(/"ends a test at its limit" has ended/u);
  expect(threshold).toBe(0);
  await left;
  for (let turn = 0; turn < 5; turn++) {
    expect(await rows()).toEqual([{ id: 1 }]);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  expect(prepared).toBe(2);
});

it.fails("leaves the database of a failed test behind", async () => {
  await pg.exec("DROP TABLE t");
  expect(1).toBe(2);
});

it.each(["a", "b"])("shares one database among tests that pass (%s)", async (name) => {
  expect(["a", "b"]).toContain(name);
  expect(await rows()).toEqual([{ id: 1 }]);
  expect(prepared).toBe(3);
});

test("refuses pg outside of its own tests", () => {
  expect(() => pg.query("SELECT 1")).toThrow(/outside of a test/u);
});
