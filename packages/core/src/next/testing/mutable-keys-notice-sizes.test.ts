/**
 * `keyChanges` and `onKeyChanges` are complete for a commit of any size.
 *
 * Law: docs, offline sync and rekeying. "A delivery that follows a rekey carries each rekey it
 * covers", of every table, and the list "is complete"; `onKeyChanges` tells the same, no later than
 * the results. It does not matter whether the rows come as a patch or as a reset. A retention of 0
 * gives neither. Every changed primary key counts, also one that changed because it contains a
 * reference to the rekeyed row.
 *
 * Within one statement the order is not told. Random histories are in mutable-keys-live.test.ts.
 */
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { KeyChange, MinnowClient } from "../owner/api.js";
import type { LiveStore } from "../owner/live-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { sure } from "./mutable-keys-model.test-support.js";
import { DAY, World } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

type Shown = Record<string, unknown>;
/** Far enough that no new key is an old one. */
const FAR = 1_000_000;
/** The most statements that one transaction spreads the rows over. */
const STATEMENTS = 10;

const PARENTS = [1, 8, 9, 10, 50, 5_000] as const;
const CHILDREN = [0, 8, 9, 1_000] as const;
const sizes = PARENTS.flatMap((parents) =>
  CHILDREN.map((children) => [parents, children] as const),
);

/** A live query with every rekey it told its page. */
interface Watched {
  readonly name: string;
  readonly db: MinnowClient;
  readonly sql: string;
  readonly store: LiveStore<Shown>;
  readonly told: KeyChange[];
}

const sorted = (changes: readonly KeyChange[]): string[] =>
  changes.map((one) => JSON.stringify(one)).sort();
/** Fails unless `told` is `groups`: each change once, and one statement after the other. */
const complete = (
  told: readonly KeyChange[],
  groups: ReadonlyArray<readonly KeyChange[]>,
  name: string,
): void => {
  expect(told.length, `rekeys that ${name} told`).toBe(groups.flat().length);
  let at = 0;
  for (const group of groups) {
    expect(sorted(told.slice(at, at + group.length)), name).toEqual(sorted(group));
    at += group.length;
  }
};

describe.each([
  ["forwarding", 10 * DAY],
  ["forwarding turned off", 0],
] as const)("with %s", (_, retention) => {
  let world: World;
  let tables = 0;
  beforeAll(async () => {
    world = await World.open([], { retention });
  });
  afterAll(() => world.close());

  describe.each(["a reference", "a reference in their key"])("children with %s", (kind) => {
    describe.each(["statement", "transaction"])("in one %s", (unit) => {
      it.each(sizes)("%i parents with %i children", async (parents, children) => {
        const [first, second] = world.tabs.map(({ db }): MinnowClient => db) as [
          MinnowClient,
          MinnowClient,
        ];
        const at = String(++tables);
        const [p, c, o] = [`p${at}`, `c${at}`, `o${at}`];
        const keyed = kind !== "a reference";
        await first.execute(`CREATE TABLE ${p} (id INTEGER PRIMARY KEY, v INTEGER)`);
        await first.execute(
          `CREATE TABLE ${c} (id INTEGER REFERENCES ${p} (id), line INTEGER, PRIMARY KEY (${
            keyed ? "id, line" : "line"
          }))`,
        );
        await first.execute(`CREATE TABLE ${o} (id INTEGER PRIMARY KEY, v INTEGER)`);
        // One row more, which keeps its key.
        const ids = Array.from({ length: parents }, (_row, k) => k + 1);
        await first.insert(p, [{ id: 0, v: 0 }, ...ids.map((id) => ({ id, v: id }))]);
        const lines = Array.from({ length: children }, (_row, line) => ({
          id: (line % parents) + 1,
          line,
        }));
        if (children > 0) await first.insert(c, lines);
        await first.insert(o, [{ id: 1, v: 0 }]);

        const heard: KeyChange[][] = [[], []];
        const stops = await Promise.all(
          [first, second].map((db, tab) =>
            db.onKeyChanges((changes) => {
              heard[tab]?.push(...changes);
            }),
          ),
        );
        const watched: Watched[] = [];
        const watch = (name: string, db: MinnowClient, sql: string, key: object = {}): void => {
          const store = db.liveQuery<Shown>(sql, [], key);
          const told: KeyChange[] = [];
          let last: unknown = null;
          store.subscribe(() => {
            const now = store.getSnapshot();
            if (now.status !== "ready" || now === last) return;
            last = now;
            told.push(...(now.keyChanges ?? []));
          });
          watched.push({ name, db, sql, store, told });
        };
        const byId = { table: p, key: "id" };
        const all = `SELECT id, v FROM ${p} ORDER BY id`;
        const other = `SELECT id, v FROM ${o} ORDER BY id`;
        watch("the keyed list", first, all, byId);
        watch("the keyed list of the second tab", second, all, byId);
        watch("the list without a key", second, all);
        watch("the first rows, keyed", first, `${all} LIMIT 3`, byId);
        watch("one row", second, `SELECT id, v FROM ${p} WHERE v = 1`, byId);
        watch("the children", first, `SELECT id, line FROM ${c} ORDER BY line`);
        watch("another table", second, other, { table: o, key: "id" });

        /** Waits until each query shows what it reads afresh. All of its rekeys came by then. */
        const shown = async (names: (one: Watched) => boolean): Promise<void> => {
          for (const one of watched.filter(names)) {
            const fresh = (await one.db.query<Shown>(one.sql)).rows();
            await vi.waitFor(
              () => {
                const now = one.store.getSnapshot();
                expect(now.status, one.name).toBe("ready");
                expect(now.rows.length, one.name).toBe(fresh.length);
                expect(now.rows.at(-1), one.name).toEqual(fresh.at(-1));
              },
              { timeout: 30_000, interval: 2 },
            );
            expect(one.store.getSnapshot().rows, one.name).toEqual(fresh);
          }
        };
        try {
          await shown(() => true);

          const groups: KeyChange[][] = [];
          const size = unit === "statement" ? parents : Math.ceil(parents / STATEMENTS);
          await first.transaction(async (tx) => {
            for (let from = 1; from <= parents; from += size) {
              const moves = ids.slice(from - 1, from - 1 + size);
              await tx.execute(
                `UPDATE ${p} SET id = id + ${String(FAR)} WHERE id >= $1 AND id <= $2`,
                [from, sure(moves.at(-1))],
              );
              const held = new Set(moves);
              groups.push([
                ...moves.map((id) => ({ table: p, from: id, to: id + FAR })),
                ...(keyed ? lines : [])
                  .filter(({ id }) => held.has(id))
                  .map(({ id, line }) => ({ table: c, from: [id, line], to: [id + FAR, line] })),
              ]);
            }
          });
          const expected = retention === 0 ? [] : groups;
          const read = ({ name }: Watched): boolean =>
            name !== "another table" && (name !== "the children" || children > 0);
          await shown(read);
          for (const one of watched.filter(read)) complete(one.told, expected, one.name);
          for (const [tab, told] of heard.entries())
            complete(told, expected, `tab ${String(tab + 1)}`);

          // The next result of a query that read none of it covers it too, and nothing comes twice.
          await first.execute(`UPDATE ${o} SET v = 1`);
          await shown(() => true);
          for (const one of watched.filter((each) => read(each) || each.name === "another table"))
            complete(one.told, expected, one.name);
          for (const [tab, told] of heard.entries())
            complete(told, expected, `tab ${String(tab + 1)}`);
        } finally {
          for (const { store } of watched) await store.close();
          for (const stop of stops) await stop();
        }
      });
    });
  });
});
