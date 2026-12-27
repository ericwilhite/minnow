/**
 * What pages see of keys that change: live results, keyed changes and key-change notices.
 *
 * Law: docs, offline sync and rekeying ("Live queries and held keys"). After each commit every live
 * result equals the same statement run afresh, also a detail view that still asks by an old key.
 * Each rekey is told once and in order, with the results that follow it, and to `onKeyChanges`
 * in every tab before those results, also when no query reads the table and when the owner changed
 * between the commit and the notice. A keyed result reports a rekeyed row as one change, and its
 * changes applied in order give the new rows.
 *
 * The histories and the model are those of mutable-keys-generated.test.ts. Limits: a query is read
 * after each commit, so results that cover several commits come only from transactions and from
 * tabs that were cut off. What the passing of time alone changes reaches a result with the next
 * change of its tables, and is compared then.
 */
import { afterAll, expect, it, vi } from "vitest";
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
    if (patch.type === "reset") return;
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
    const renamed = new Map<unknown, unknown>();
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
        renamed.set(change.from, change.key);
      }
    expect([...held.values()].sort((a, b) => a.n - b.n)).toEqual(
      [...next].sort((a, b) => a.n - b.n),
    );
    // Each row that was told to have a new key, and is here under it, is one change.
    const after = new Map(next.map((row) => [row[key], row]));
    for (const [from, row] of before) {
      let to = from;
      for (const change of keyChanges)
        if (change.table === table && Object.is(change.from, to)) to = change.to;
      if (to === from) expect(renamed.has(from), label).toBe(false);
      else if (after.get(to)?.n === row.n && !before.has(to)) {
        expect(renamed.get(from), `${label} after ${show(keyChanges)}`).toEqual(to);
        reach.reach("a keyed row under a new key");
      } else if (before.has(to)) reach.reach("a row merged into another of the result");
    }
  }
  async close(): Promise<void> {
    this.#stop();
    await this.store.close();
  }
}

/** Every rekey so far, by the statement that made it. Within one the order is not told. */
class Expected {
  readonly #groups: Change[][] = [];
  length = 0;
  constructor(private readonly world: World) {}
  add(changes: readonly Change[]): void {
    let at = -1;
    for (const change of changes) {
      if (change.statement !== at) this.#groups.push([]);
      at = change.statement;
      this.#groups.at(-1)?.push(change);
      this.length++;
    }
  }
  /** Fails unless `told` is what was committed from `start` on, each once and in order. */
  check(told: readonly KeyChange[], start: number, whole: boolean, label: string): void {
    if (whole) expect(told.length, `${label}: ${show(told)}`).toBe(this.length - start);
    let at = 0;
    for (const group of this.#groups) {
      const from = at - start;
      at += group.length;
      if (from < 0) continue;
      const part = told.slice(from, from + group.length).map(show);
      const all = group.map((change) => show(this.world.notice(change)));
      if (part.length === group.length) expect(part.sort(), label).toEqual(all.sort());
      else expect(all, label).toEqual(expect.arrayContaining(part));
    }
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
      const retention = 10 * DAY;
      const world = await World.open(tables, { seed, retention });
      const watched: Array<Watched & { readonly tab: number; readonly since: number }> = [];
      try {
        const model = new KeyModel(tables, retention);
        const expected = new Expected(world);
        const history = new History(world, model, draw);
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
            ),
            { tab, since },
          );
          watched.push(one);
          await settled(errors, () => {
            expect(store.getSnapshot().status, name).toBe("ready");
          });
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
              if ((MUTABLE_KEYS_LIVE_REACH as readonly string[]).includes(state))
                reach.reach(state as State);
            },
            before: () => {
              turns = new Set();
              // What a tab missed while it was cut off reaches it from the next owner.
              if (!draw.chance(0.15)) return Promise.resolve(false);
              world.cutOff(1);
              peer.alone = true;
              return Promise.resolve(true);
            },
            committed: async (changes, wasCutOff) => {
              expected.add(changes);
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
                expected.check(one.told, one.since, false, `with the results of ${one.name}`);
              }
              if (!wasCutOff) expect(turns.size, "turns of one commit").toBeLessThanOrEqual(1);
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
