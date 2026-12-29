/**
 * Following keys held in a page, one documented rule each: `onKeyChanges`, `keyChanges` and the
 * keyed changes of a live result. Random histories of them are in mutable-keys-live.test.ts.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { KeyChange, MinnowClient } from "../owner/api.js";
import type { LiveStore } from "../owner/live-store.js";
import { DAY, World } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: 60_000 });

interface Order {
  readonly order_id: number;
  readonly status: string;
}
let world: World;
let first: MinnowClient;
let second: MinnowClient;

const start = async (retention?: number): Promise<void> => {
  world = await World.open([], retention === undefined ? {} : { retention });
  [first, second] = world.tabs.map(({ db }): MinnowClient => db) as [MinnowClient, MinnowClient];
  for (const sql of [
    "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
    "CREATE TABLE other (id INTEGER PRIMARY KEY)",
    "INSERT INTO orders VALUES (-1, 'offline'), (7, 'old')",
    "INSERT INTO other VALUES (1)",
  ])
    await first.execute(sql);
};
beforeEach(() => start());
afterEach(() => world.close());

const rekey = (from: number, to: number): Promise<unknown> =>
  first.execute("UPDATE orders SET order_id = $1 WHERE order_id = $2", [to, from]);
const change = (from: number, to: number): KeyChange => ({ table: "orders", from, to });
const soon = (check: () => void): Promise<void> => vi.waitFor(check, { timeout: 10_000 });
/** Time for a notice that must not come: a later commit of another table has been told. */
const quiet = async (heard: readonly KeyChange[]): Promise<void> => {
  const next = heard.filter(({ table }) => table === "other").length + 1;
  await first.execute("UPDATE other SET id = $1 WHERE id = $2", [next + 1, next]);
  await soon(() => {
    expect(heard.at(-1)).toEqual({ table: "other", from: next, to: next + 1 });
  });
};

/** What a live result told, update by update. */
const watch = async (
  db: MinnowClient,
  sql: string,
  params: readonly number[] = [],
): Promise<{
  readonly store: LiveStore<Order>;
  readonly told: Array<{ rows: unknown; keyChanges: unknown; changes: unknown[] }>;
}> => {
  const store = db.liveQuery<Order>(sql, params, { key: "order_id", table: "orders" });
  const told: Array<{ rows: unknown; keyChanges: unknown; changes: unknown[] }> = [];
  store.subscribe(() => {
    const now = store.getSnapshot();
    if (now.status !== "ready") return;
    told.push({
      rows: now.rows.map((row) => row.order_id),
      keyChanges: now.keyChanges,
      changes: (now.changes ?? []).map((one) =>
        one.type === "rekey"
          ? [one.type, one.from, one.key, one.previousIndex, one.index]
          : one.type === "delete"
            ? [one.type, one.key]
            : [one.type, one.row.order_id],
      ),
    });
  });
  await soon(() => {
    expect(store.getSnapshot().status).toBe("ready");
  });
  told.length = 0;
  return { store, told };
};

describe("onKeyChanges", () => {
  const listen = async (
    db: MinnowClient,
  ): Promise<{ readonly heard: KeyChange[]; readonly stop: () => Promise<void> }> => {
    const heard: KeyChange[] = [];
    const stop = await db.onKeyChanges((changes) => heard.push(...changes));
    return { heard, stop };
  };

  it("tells every tab of rekeys and merges in any table, with no live query open", async () => {
    await rekey(7, 70);
    const tabs = [await listen(first), await listen(second)];
    await rekey(-1, 2);
    await rekey(2, 3);
    await first.mergeKey("orders", 3, 70);
    await quiet(tabs[0]?.heard ?? []);
    for (const { heard } of tabs)
      await soon(() => {
        // Not the rekey from before it was called.
        expect(heard).toEqual([
          change(-1, 2),
          change(2, 3),
          change(3, 70),
          { table: "other", from: 1, to: 2 },
        ]);
      });
  });

  it("a swap says nothing, and a shift names only the key it retires", async () => {
    const { heard } = await listen(second);
    await first.update("orders", { keys: [-1, 7], changes: { order_id: [7, -1] } });
    await first.update("orders", { keys: [-1, 7], changes: { order_id: [7, 8] } });
    await quiet(heard);
    expect(heard.slice(0, -1)).toEqual([change(-1, 7)]);
  });

  it("a key that a child leaves and gets back with its parent is told each time", async () => {
    await first.execute("CREATE TABLE p (id INTEGER PRIMARY KEY)");
    await first.execute(`CREATE TABLE d (r INTEGER REFERENCES p (id), line INTEGER,
      PRIMARY KEY (r, line))`);
    await first.execute("INSERT INTO p VALUES (1), (2)");
    await first.execute("INSERT INTO d VALUES (1, 1)");
    const { heard } = await listen(second);
    for (let k = 0; k < 3; k++) await first.execute("UPDATE p SET id = 3 - id");
    await quiet(heard);
    const there = { table: "d", from: [1, 1], to: [2, 1] };
    const back = { table: "d", from: [2, 1], to: [1, 1] };
    expect(heard.slice(0, -1)).toEqual([there, back, there]);
  });

  it("a rollback says nothing, and two rekeys in one transaction are two changes", async () => {
    const { heard } = await listen(second);
    await first
      .transaction(async (tx) => {
        await tx.execute("UPDATE orders SET order_id = 2 WHERE order_id = -1");
        throw new Error("undo");
      })
      .catch(() => undefined);
    await first.transaction(async (tx) => {
      await tx.execute("UPDATE orders SET order_id = 3 WHERE order_id = -1");
      await tx.execute("UPDATE orders SET order_id = 4 WHERE order_id = -1");
    });
    await quiet(heard);
    expect(heard.slice(0, -1)).toEqual([change(-1, 3), change(3, 4)]);
  });

  it("goes on through a new owner, which tells once what was committed in between", async () => {
    const { heard } = await listen(second);
    await rekey(-1, 2);
    await soon(() => {
      expect(heard).toHaveLength(1);
    });
    for (const [ending, from] of [
      ["close", 2],
      ["kill", 3],
      ["power loss", 4],
    ] as const) {
      world.cutOff(1);
      await rekey(from, from + 1);
      await world.reopen(ending);
    }
    await rekey(5, 6);
    await quiet(heard);
    expect(heard.slice(0, -1)).toEqual(
      [-1, 2, 3, 4, 5].map((from) => change(from, Math.max(from, 1) + 1)),
    );
  });

  it("after a gap longer than the retention it starts again, and repeats nothing", async () => {
    const { heard } = await listen(second);
    await rekey(-1, 2);
    await soon(() => {
      expect(heard).toHaveLength(1);
    });
    world.cutOff(1);
    await rekey(2, 3);
    world.pass(11 * DAY);
    await first.compact();
    await world.reopen("close");
    await quiet(heard);
    const between = heard.slice(1, -1);
    expect([[], [change(2, 3)]]).toContainEqual(between);
  });

  it("hears all while a live query that is behind asks for changes that expired", async () => {
    const pad = "x".repeat(1_000);
    await first.execute("CREATE TABLE big (id TEXT PRIMARY KEY)");
    for (let part = 0; part < 3; part++)
      await first.insert(
        "big",
        Array.from({ length: 500 }, (_, k) => ({ id: `${String(part)}-${String(k)}-${pad}` })),
      );
    const { heard } = await listen(second);
    const { told } = await watch(second, "SELECT order_id, status FROM orders ORDER BY status");
    // More than a page keeps, and no result of the live query shows them.
    for (let part = 0; part < 3; part++)
      await first.execute(`UPDATE big SET id = 'new-' || id WHERE id LIKE '${String(part)}-%'`);
    await soon(() => {
      expect(heard).toHaveLength(1_500);
    });
    world.pass(11 * DAY);
    heard.length = 0;
    // The page hears late, so commits come while it opens the stream again.
    const port = world.tabs[1]?.port;
    const deliver = port?.onmessage?.bind(port);
    if (port === undefined || deliver === undefined) throw new Error("the tab has no port");
    port.onmessage = (event) => setTimeout(() => deliver(event), 4);
    const commits: Array<Promise<unknown>> = [];
    for (let id = 1; id <= 200; id++) {
      if (id === 20) commits.push(rekey(-1, 2));
      commits.push(first.execute("UPDATE other SET id = $1 WHERE id = $2", [id + 1, id]));
      if (id % 5 === 0) await new Promise((resolve) => setTimeout(resolve, 1));
    }
    await Promise.all(commits);
    await soon(() => {
      expect(heard.at(-1)).toEqual({ table: "other", from: 200, to: 201 });
    });
    expect(heard.filter(({ table }) => table === "other").map(({ from }) => from)).toEqual(
      Array.from({ length: 200 }, (_, k) => k + 1),
    );
    await soon(() => {
      expect(told).toHaveLength(1);
    });
    expect(told[0]?.changes).toEqual([["rekey", -1, 2, 0, 0]]);
    expect(told[0]?.keyChanges).toContainEqual(change(-1, 2));
  });

  it("ends when it is stopped, and stopping twice is no error", async () => {
    const [stopped, other] = [await listen(second), await listen(second)];
    await stopped.stop();
    await stopped.stop();
    await rekey(-1, 2);
    await quiet(other.heard);
    expect(stopped.heard).toEqual([]);
  });

  it("an error of one listener goes to its onError, and the others still hear", async () => {
    const errors: unknown[] = [];
    const wrong = new Error("listener");
    await second.onKeyChanges(
      () => {
        throw wrong;
      },
      { onError: (error) => errors.push(error) },
    );
    const { heard } = await listen(second);
    const { told } = await watch(second, "SELECT order_id, status FROM orders ORDER BY 1");
    await rekey(-1, 2);
    await quiet(heard);
    await soon(() => {
      expect(told.at(0)).toMatchObject({ rows: [2, 7] });
    });
    expect(errors).toEqual([wrong, wrong]);
  });

  it("with a retention of 0 it is silent, and so are live results", async () => {
    await world.close();
    await start(0);
    const { heard } = await listen(second);
    const { told } = await watch(second, "SELECT order_id, status FROM orders ORDER BY 1");
    await rekey(-1, 2);
    await soon(() => {
      expect(told.at(-1)).toMatchObject({ rows: [2, 7], keyChanges: [] });
    });
    expect(heard).toEqual([]);
  });
});

describe("live results", () => {
  const LIST = "SELECT order_id, status FROM orders ORDER BY order_id";
  const DETAIL = "SELECT order_id, status FROM orders WHERE order_id = $1";

  it("a rekeyed row is one change, and the result carries the rekey", async () => {
    const { told } = await watch(second, LIST);
    await rekey(-1, 9);
    await soon(() => {
      expect(told).toEqual([
        {
          rows: [7, 9],
          keyChanges: [change(-1, 9)],
          changes: expect.arrayContaining([["rekey", -1, 9, 0, 1]]) as unknown,
        },
      ]);
    });
  });

  it("several steps in one update are one change of the row", async () => {
    const { told } = await watch(second, LIST);
    await first.transaction(async (tx) => {
      await tx.execute("UPDATE orders SET order_id = 2 WHERE order_id = -1");
      await tx.execute("UPDATE orders SET order_id = 3 WHERE order_id = 2");
    });
    await soon(() => {
      expect(told).toEqual([
        {
          rows: [3, 7],
          keyChanges: [change(-1, 2), change(2, 3)],
          changes: [["rekey", -1, 3, 0, 0]],
        },
      ]);
    });
  });

  it("a view by the old key follows rekeys and merges, and shows the current key", async () => {
    const { store, told } = await watch(second, DETAIL, [-1]);
    await rekey(-1, 9);
    await soon(() => {
      expect(store.getSnapshot().rows).toEqual([{ order_id: 9, status: "offline" }]);
    });
    await rekey(9, 10);
    await soon(() => {
      expect(store.getSnapshot().rows).toEqual([{ order_id: 10, status: "offline" }]);
    });
    await first.mergeKey("orders", 10, 7);
    await soon(() => {
      expect(store.getSnapshot().rows).toEqual([{ order_id: 7, status: "old" }]);
    });
    expect(told.flatMap(({ keyChanges }) => keyChanges)).toEqual([
      change(-1, 9),
      change(9, 10),
      change(10, 7),
    ]);
  });

  it("a view by an old key follows its row through a swap", async () => {
    await rekey(-1, 9);
    const { store } = await watch(second, DETAIL, [-1]);
    await first.update("orders", { keys: [9, 7], changes: { order_id: [7, 9] } });
    await soon(() => {
      expect(store.getSnapshot().rows).toEqual([{ order_id: 7, status: "offline" }]);
    });
  });

  it("a view by an old key stays as it is when the key expires, until its table changes", async () => {
    await rekey(-1, 9);
    const { store, told } = await watch(second, DETAIL, [-1]);
    world.pass(11 * DAY);
    await first.execute("UPDATE other SET id = 5");
    await first.compact();
    expect(told).toEqual([]);
    expect(store.getSnapshot().rows).toEqual([{ order_id: 9, status: "offline" }]);
    await first.execute("UPDATE orders SET status = 'new' WHERE order_id = 9");
    await soon(() => {
      expect(store.getSnapshot().rows).toEqual([]);
    });
  });

  it("a merge of two rows of the result deletes the source and keeps the target", async () => {
    const { told } = await watch(second, LIST);
    await first.mergeKey("orders", -1, 7);
    await soon(() => {
      expect(told).toEqual([
        {
          rows: [7],
          keyChanges: [change(-1, 7)],
          changes: expect.arrayContaining([["delete", -1]]) as unknown,
        },
      ]);
    });
    expect(told[0]?.changes.some((one) => (one as unknown[])[0] === "rekey")).toBe(false);
  });

  it.each([
    ["the default retention", undefined],
    ["a retention of 0", 0],
  ])(
    "a merge into a row that then gets another key is a delete and a rekey, with %s",
    async (_, retention) => {
      if (retention !== undefined) {
        await world.close();
        await start(retention);
      }
      const { told } = await watch(second, LIST);
      await first.transaction(async (tx) => {
        await tx.mergeKey("orders", -1, 7);
        await tx.execute("UPDATE orders SET order_id = 8 WHERE order_id = 7");
      });
      await soon(() => {
        expect(told).toEqual([
          {
            rows: [8],
            keyChanges: retention === 0 ? [] : [change(-1, 7), change(7, 8)],
            changes: [
              ["delete", -1],
              ["rekey", 7, 8, 1, 0],
            ],
          },
        ]);
      });
    },
  );

  it("the results of one commit share one list of its rekeys", async () => {
    const all = await Promise.all([1, 2].map(() => watch(second, LIST)));
    await rekey(-1, 9);
    await soon(() => {
      for (const { told } of all) expect(told).toMatchObject([{ keyChanges: [change(-1, 9)] }]);
    });
    expect(all[0]?.told[0]?.keyChanges).toBe(all[1]?.told[0]?.keyChanges);
    expect(Object.isFrozen(all[0]?.told[0]?.keyChanges)).toBe(true);
  });

  describe("with a retention of 0", () => {
    beforeEach(async () => {
      await world.close();
      await start(0);
    });

    it("a row that takes the key of a deleted row of the result is no rekey", async () => {
      const { told } = await watch(second, LIST);
      await first.transaction(async (tx) => {
        await tx.execute("DELETE FROM orders WHERE order_id = 7");
        await tx.execute("UPDATE orders SET order_id = 7 WHERE order_id = -1");
      });
      await soon(() => {
        expect(told).toEqual([
          {
            rows: [7],
            keyChanges: [],
            changes: [
              ["delete", -1],
              ["update", 7],
              ["move", 7],
            ],
          },
        ]);
      });
    });

    it("a merge deletes the source and keeps the target", async () => {
      const { told } = await watch(second, LIST);
      await first.mergeKey("orders", -1, 7);
      await soon(() => {
        expect(told).toMatchObject([{ rows: [7], keyChanges: [] }]);
      });
      expect(told[0]?.changes).toContainEqual(["delete", -1]);
      expect(told[0]?.changes.some((one) => (one as unknown[])[0] === "rekey")).toBe(false);
    });
  });

  it("an update carries the rekeys of every table, also of ones the query does not read", async () => {
    const { told } = await watch(second, LIST);
    await first.transaction(async (tx) => {
      await tx.execute("UPDATE other SET id = 5 WHERE id = 1");
      await tx.execute("UPDATE orders SET status = 'x' WHERE order_id = 7");
    });
    await soon(() => {
      expect(told.flatMap(({ keyChanges }) => keyChanges)).toEqual([
        { table: "other", from: 1, to: 5 },
      ]);
    });
  });
});
