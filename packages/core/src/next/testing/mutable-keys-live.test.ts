/**
 * What pages see of keys that change: live results, keyed changes and key-change notices.
 *
 * Law: docs, offline sync and rekeying ("Live queries and held keys"). After each commit every live
 * result equals the same statement run afresh, also a detail view that still asks by an old key.
 * Each rekey is told once and in order, with the results that follow it, and to `onKeyChanges`
 * in every tab before those results, also when no query reads the table and when the owner changed
 * between the commit and the notice. A keyed result reports a rekeyed row as one change, unless it
 * showed the new key before, and its changes applied in order give the new rows. A row that took the
 * key of a deleted one goes on as that one, since an old key names the row that has its current key
 * now. A swap is not told, so of rows that swap keys and also get new ones each goes on as the row
 * that has the told key, as when these changes come one by one. New rows bring all rekeys since the last ones,
 * however many, and also when they come as a reset. With forwarding turned off the changes still
 * apply in order, and nothing tells of a rekey.
 *
 * The histories and the model are those of mutable-keys-generated.test.ts. Limits: a query is read
 * after each commit, so results that cover several commits come only from transactions and from
 * tabs that were cut off. What the passing of time alone changes reaches a result with the next
 * change of its tables, and is compared then. Of a chain (1 to 2, 2 to 3) either answer passes for
 * the row that gives up key 2, as the result still shows that key. With forwarding turned off no told
 * change shows which rows swapped, so there a row may go on as another one that is still shown.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import { createReach, MUTABLE_KEYS_LIVE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { KeyChange, Param } from "../owner/api.js";
import type { LiveStore } from "../owner/live-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { Draw, History, randomTables, show } from "./mutable-keys-history.test-support.js";
import { KeyModel, type Change, type Key, sure } from "./mutable-keys-model.test-support.js";
import { EnginePeer, play } from "./mutable-keys-play.test-support.js";
import { DAY, kindOf, World, type Shaped } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("mutable keys, live", MUTABLE_KEYS_LIVE_REACH);
afterAll(() => {
  reach.assertReached();
});
type State = (typeof MUTABLE_KEYS_LIVE_REACH)[number];

const HISTORIES = 3;
type LiveRow = Record<string, unknown> & { readonly n: number };

/** A live query and everything it told its page. */
class Watched {
  rows: readonly LiveRow[] = [];
  readonly told: KeyChange[] = [];
  updates = 0;
  /** The rows of the last check. */
  checked = "";
  /** The table of a view by one key, and when it was last known to be up to date. */
  of: string | null = null;
  asOf = 0;
  readonly #stop: () => void;
  #last: unknown = null;
  constructor(
    readonly name: string,
    readonly sql: string,
    readonly params: readonly Param[],
    readonly store: LiveStore<LiveRow>,
    private readonly keyed: { readonly table: string; readonly key: string } | null,
    onUpdate: (one: Watched) => void,
    onError: (error: unknown) => void,
    private readonly forwarding: boolean,
    private readonly reached: (state: State) => void = () => undefined,
  ) {
    const update = (): void => {
      const now = store.getSnapshot();
      if (now.status === "error") throw now.error as Error;
      if (now.status !== "ready" || now === this.#last) return;
      this.#last = now;
      this.told.push(...(now.keyChanges ?? []));
      const before = this.rows;
      this.rows = now.rows;
      this.updates++;
      if (this.updates > 1) this.#compare(before, now);
      onUpdate(this);
    };
    // The store keeps an error of its listener to itself.
    this.#stop = store.subscribe(() => {
      try {
        update();
      } catch (error) {
        onError(error);
      }
    });
  }
  /** The changes of a keyed result, applied in order, and what `rekey` may say. */
  #compare(rows: readonly LiveRow[], now: ReturnType<LiveStore<LiveRow>["getSnapshot"]>): void {
    if (this.keyed === null || now.status !== "ready") return;
    const { table, key } = this.keyed;
    const { patch, changes, keyChanges = [] } = now;
    if (patch === undefined || changes === undefined) throw new Error("a keyed result has changes");
    if (!this.forwarding) expect(keyChanges, "forwarding is off").toEqual([]);
    if (patch.type === "reset") {
      if (keyChanges.length > 0) this.reached("reset with key changes");
      return;
    }
    const next = now.rows;
    const before = new Map(rows.map((row) => [row[key], row]));
    const held = new Map(before);
    const label = `${this.name}: ${show(changes)}`;
    const take = (from: unknown): void => {
      expect(held.delete(from), `${label} names ${show(from)}`).toBe(true);
    };
    const put = (row: LiveRow, index: number): void => {
      expect(held.has(row[key]), `${label} repeats ${show(row[key])}`).toBe(false);
      expect(next[index], label).toBe(row);
      held.set(row[key], row);
    };
    const renamed = new Map<unknown, LiveRow>();
    for (const change of changes)
      if (change.type === "delete") take(change.key);
      else if (change.type === "insert") put(change.row, change.index);
      else if (change.type === "update") {
        take(change.row[key]);
        put(change.row, change.index);
      } else if (change.type === "rekey") {
        take(change.from);
        put(change.row, change.index);
        expect(before.has(change.key), `${label} moves onto a key it showed`).toBe(false);
        renamed.set(change.from, change.row);
      }
    const byNumber = (all: Iterable<LiveRow>): LiveRow[] => [...all].sort((a, b) => a.n - b.n);
    expect(byNumber(held.values())).toEqual(byNumber(next));
    // A row keeps its number under every key, unless an upsert replaced it: then it has a new one.
    const numbers = new Set(rows.map(({ n }) => n));
    const told = (key: unknown): unknown =>
      keyChanges.reduce((at, one) => (one.table === table && one.from === at ? one.to : at), key);
    if (this.forwarding) {
      // Of the keys that lead to one new key, exactly one goes on under it.
      const heirs = new Map<unknown, unknown[]>();
      for (const from of before.keys())
        if (told(from) !== from) heirs.set(told(from), [...(heirs.get(told(from)) ?? []), from]);
      for (const [from, row] of renamed)
        expect(heirs.get(row[key]), `${label} moves ${show(from)}`).toContain(from);
      for (const [to, froms] of heirs)
        if (!before.has(to) && next.some((row) => row[key] === to))
          expect(froms.filter((from) => renamed.has(from)).length, `${label}: to ${show(to)}`).toBe(
            1,
          );
    }
    /** Rows that go on as another one. */
    const took = new Set<number>();
    for (const [from, row] of renamed) {
      if (row.n === sure(before.get(from)).n || !numbers.has(row.n)) continue;
      took.add(row.n);
      if (this.forwarding) this.reached("a row that goes on as another one");
      else {
        const own = rows.find((one) => one.n === row.n)?.[key];
        const swapped = renamed.has(own) || next.some((one) => one[key] === own);
        expect(swapped, `${label} mixes up two rows`).toBe(true);
      }
    }
    const shown = new Set(next.map((row) => row[key]));
    for (const [from, { n }] of before) {
      const to = next.find((row) => row.n === n)?.[key];
      if (to !== undefined && !shown.has(from) && !before.has(to) && !took.has(n)) {
        expect(renamed.get(from)?.n, `${label} leaves out ${show(from)}`).toBe(n);
        this.reached("a keyed row under a new key");
      }
      const merged = keyChanges.find((one) => one.table === table && one.from === from);
      if (merged === undefined || !before.has(merged.to)) continue;
      this.reached("a row merged into another of the result");
      if (renamed.has(merged.to)) this.reached("a row merged into one that then got another key");
    }
  }
  async close(): Promise<void> {
    this.#stop();
    await this.store.close();
  }
}

/** Every rekey so far, by the statement that made it. Within one the order is not told. */
class Expected {
  readonly #groups: Array<{ readonly until: number; readonly changes: Change[] }> = [];
  length = 0;
  constructor(
    private readonly world: World,
    private readonly model: KeyModel,
  ) {}
  add(changes: readonly Change[]): void {
    const until = this.model.now + this.model.retention;
    let at = -1;
    for (const change of changes) {
      if (change.statement !== at) this.#groups.push({ until, changes: [] });
      at = change.statement;
      this.#groups.at(-1)?.changes.push(change);
      this.length++;
    }
  }
  /**
   * Fails unless `told` is what was committed from `start` on, each once and in order; `whole`:
   * up to now. What expired before a result could bring it may be missing.
   */
  check(told: readonly KeyChange[], start: number, whole: boolean, label: string): void {
    let from = 0;
    let at = 0;
    for (const { until, changes } of this.#groups) {
      from += changes.length;
      if (from <= start) continue;
      const all = changes.map((change) => show(this.world.notice(change))).sort();
      const part = told
        .slice(at, at + changes.length)
        .map(show)
        .sort();
      if (show(part) === show(all)) at += changes.length;
      else if (this.model.now < until) {
        if (whole || part.length > 0) expect(part, label).toEqual(all);
        return;
      }
    }
    expect(told.slice(at), `${label}: more than was committed`).toEqual([]);
  }
}

/** Waits for `check`, but not once a listener has failed. */
const settled = async (errors: readonly unknown[], check: () => void): Promise<void> => {
  await vi.waitFor(
    () => {
      if (errors.length === 0) check();
    },
    { timeout: 15_000, interval: 1 },
  );
  if (errors.length > 0) throw errors[0];
};

for (const seed of seedsFor("next-mutable-keys-live", [0x4c01, 0x4c02, 0x4c03]))
  it(`live results and notices follow every rekey (seed ${String(seed)})`, async () => {
    for (let k = 0; k < HISTORIES; k++) {
      reach.beginHistory();
      const draw = new Draw(seed * 1000 + k);
      const tables = randomTables(draw);
      // The last history of each seed has forwarding turned off.
      const retention = k === HISTORIES - 1 ? 0 : 10 * DAY;
      if (retention === 0) reach.reach("forwarding turned off");
      const world = await World.open(tables, { seed, retention });
      const watched: Array<Watched & { readonly tab: number; readonly since: number }> = [];
      try {
        const model = new KeyModel(tables, retention);
        const expected = new Expected(world, model);
        const history = new History(world, model, draw);
        history.wide = 0.25;
        history.chained = 0.5;
        // One listener in each tab. Live queries of the second table come from the second tab.
        const heard: KeyChange[][] = [[], []];
        const errors: unknown[] = [];
        for (const tab of [0, 1])
          await world.tabs[tab]?.db.onKeyChanges(
            (changes) => {
              expect(changes.length, "a notice says something").toBeGreaterThan(0);
              heard[tab]?.push(...changes);
            },
            { onError: (error) => errors.push(error) },
          );
        // The results of one commit reach a tab in one turn.
        let turn = 0;
        let turns = new Set<number>();
        const watch = async (
          tab: number,
          name: string,
          sql: string,
          params: readonly Param[] = [],
          keyed: { table: string; key: string } | null = null,
        ): Promise<Watched> => {
          const since = expected.length;
          const db = sure(world.tabs[tab]?.db);
          const store = db.liveQuery<LiveRow>(sql, params, keyed === null ? {} : (keyed as never));
          const one = Object.assign(
            new Watched(
              name,
              sql,
              params,
              store,
              keyed,
              (now) => {
                if (now.updates === 1) return;
                if (tab === 0) {
                  turns.add(turn);
                  setImmediate(() => turn++);
                }
                const known = heard[tab]?.length ?? 0;
                if (known < since + now.told.length)
                  errors.push(new Error(`${name} came before the notice of its rekeys`));
              },
              (error) => errors.push(error),
              retention > 0,
              (state) => {
                reach.reach(state);
              },
            ),
            { tab, since },
          );
          watched.push(one);
          await settled(errors, () => {
            expect(store.getSnapshot().status, name).toBe("ready");
          });
          one.checked = show(one.rows);
          return one;
        };
        for (const [at, table] of tables.entries()) {
          const single = table.key.length === 1;
          const key = sure(table.key[0]);
          await watch(
            at % 2,
            `all of ${table.name}`,
            `SELECT * FROM ${table.name} ORDER BY n`,
            [],
            single ? { table: table.name, key } : null,
          );
          for (const { columns, to } of table.references.slice(0, 1))
            await watch(
              0,
              `${table.name} with ${to}`,
              `SELECT x.n, y.n AS other, y.v FROM ${table.name} AS x LEFT JOIN ${to} AS y ON ${columns
                .map(
                  (column, k2) =>
                    `y.${sure(tables.find((one) => one.name === to)?.key[k2])} = x.${column}`,
                )
                .join(" AND ")} ORDER BY x.n`,
            );
        }
        /** A detail view by one key, which it keeps whatever happens to the row. */
        const detail = async (table: Shaped, key: Key): Promise<void> => {
          const one = await watch(
            draw.below(2),
            `${table.name} by ${show(key)}`,
            `SELECT * FROM ${table.name} WHERE ${table.key
              .map((column, at) => `${column} = $${String(at + 1)}`)
              .join(" AND ")}`,
            key.map((n, at) => kindOf(table, sure(table.key[at])).js(n)),
          );
          one.of = table.name;
          one.asOf = model.now;
        };

        const changedAt = new Map<string, number>();
        const held = new Map<string, string>();
        let begun = false;
        // An owner that starts brings every result anew, maybe in more than one turn and only during
        // the next step.
        let starting = 0;
        const peer = new EnginePeer(world);
        await play(
          draw,
          tables,
          model,
          peer,
          history,
          { steps: 18, asked: 0 },
          {
            reach: (state) => {
              if (["close", "kill", "power loss"].includes(state)) starting = 2;
              if ((MUTABLE_KEYS_LIVE_REACH as readonly string[]).includes(state))
                reach.reach(state as State);
            },
            before: async () => {
              if (!begun)
                for (const one of watched) {
                  const fresh = (await world.db.query<LiveRow>(one.sql, one.params)).rows();
                  await settled(errors, () => {
                    expect(one.rows, `${one.name} at first`).toEqual(fresh);
                  });
                  one.checked = show(one.rows);
                }
              begun = true;
              turns = new Set();
              // What a tab missed while it was cut off reaches it from the next owner.
              if (!draw.chance(0.15)) return false;
              world.cutOff(1);
              peer.alone = true;
              return true;
            },
            committed: async (changes, wasCutOff) => {
              expected.add(changes);
              if (changes.length > 8) reach.reach("more than eight keys retired in one commit");
              if (wasCutOff) {
                await world.reopen(draw.one(["close", "kill", "power loss"] as const));
                peer.alone = false;
                if (changes.length > 0) reach.reach("told by the next owner");
              }
              await settled(errors, () => {
                for (const [tab, told] of heard.entries())
                  expected.check(told, 0, true, `notices of tab ${String(tab)}`);
              });
              for (const { name } of tables) {
                const rows = show(model.all(name));
                if (held.get(name) !== rows) changedAt.set(name, model.now);
                held.set(name, rows);
              }
              for (const one of watched) {
                // Time alone changes no live result; the next change of its table does.
                if (
                  one.of !== null &&
                  changedAt.get(one.of) !== model.now &&
                  one.asOf !== model.now
                )
                  continue;
                one.asOf = model.now;
                const fresh = (await world.db.query<LiveRow>(one.sql, one.params)).rows();
                await settled(errors, () => {
                  expect(one.store.getSnapshot(), one.name).toMatchObject({ status: "ready" });
                  expect(one.rows, one.name).toEqual(fresh);
                });
                // New rows bring every rekey since the last ones, of any table. Without new rows
                // there may be no result to bring them.
                const rows = show(one.rows);
                expected.check(
                  one.told,
                  one.since,
                  one.checked !== rows,
                  `with the results of ${one.name}`,
                );
                one.checked = rows;
              }
              if (wasCutOff) starting = 2;
              if (starting > 0) starting--;
              else expect(turns.size, "turns of one commit").toBeLessThanOrEqual(1);
              if (watched.length < 12 && draw.chance(0.4)) {
                const table = draw.one(tables);
                const key = history.any(table);
                if (model.retired(table.name, key) !== null) reach.reach("a view by an old key");
                await detail(table, key);
              }
            },
          },
        );
      } finally {
        for (const one of watched) await one.close().catch(() => undefined);
        await world.close();
      }
    }
  });

describe.each([
  ["forwarding turned off", 0],
  ["forwarding", 10 * DAY],
] as const)("the changes of a keyed result can be applied in order, with %s", (_, retention) => {
  it.each([
    ["a rekey", ["CASE id WHEN 1 THEN 9 ELSE id END"], [9, 2, 3], [[1, 9]]],
    ["a chain", ["CASE id WHEN 1 THEN 2 WHEN 2 THEN 9 ELSE id END"], [2, 9, 3], []],
    ["a swap", ["CASE id WHEN 1 THEN 2 WHEN 2 THEN 1 ELSE id END"], [2, 1, 3], []],
    ["a cycle", ["CASE id WHEN 1 THEN 2 WHEN 2 THEN 3 ELSE 1 END"], [2, 3, 1], []],
    ["a shift up", ["id + 1"], [2, 3, 4], []],
    ["a shift down", ["id - 1"], [0, 1, 2], []],
    [
      "a swap and then a rekey",
      ["CASE id WHEN 1 THEN 2 WHEN 2 THEN 1 ELSE id END", "CASE id WHEN 1 THEN 9 ELSE id END"],
      [2, 9, 3],
      [[1, 9]],
    ],
    [
      "a rekey and then a cycle",
      ["id + 10", "CASE id WHEN 11 THEN 12 WHEN 12 THEN 13 ELSE 11 END"],
      [12, 13, 11],
      [
        [1, 11],
        [2, 12],
        [3, 13],
      ],
    ],
  ] as const)("%s", async (_name, steps, ids, rekeys) => {
    const world = await World.open([], { retention });
    const errors: unknown[] = [];
    let watched: Watched | null = null;
    try {
      const { db } = world;
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
      await db.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)");
      const sql = "SELECT id, n FROM t ORDER BY id";
      const keyed = { table: "t", key: "id" };
      const one = new Watched(
        "t",
        sql,
        [],
        db.liveQuery<LiveRow>(sql, [], keyed as never),
        keyed,
        () => undefined,
        (error) => errors.push(error),
        retention > 0,
      );
      watched = one;
      await settled(errors, () => {
        expect(one.updates).toBe(1);
      });
      await db.transaction(async (tx) => {
        for (const next of steps) await tx.execute(`UPDATE t SET id = ${next}`);
      });
      await settled(errors, () => {
        expect(one.updates).toBe(2);
      });
      expect([...one.rows].sort((a, b) => a.n - b.n).map(({ id }) => id)).toEqual(ids);
      const now = one.store.getSnapshot();
      const changed = now.status === "ready" ? (now.changes ?? []) : [];
      expect(changed.flatMap((c) => (c.type === "rekey" ? [[c.from, c.key]] : []))).toEqual(rekeys);
    } finally {
      await watched?.close();
      await world.close();
    }
  });
});
